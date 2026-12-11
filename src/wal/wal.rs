use std::{
  io,
  path::PathBuf,
  sync::{atomic::Ordering, Arc},
  time::Duration,
};

use crossbeam_utils::Backoff;

use crate::{
  background::EventBus,
  blob::BlobMetadata,
  disk::{IOPool, Pointer},
  metrics::{measure, MetricsRegistry},
  page::PageAllocator,
  table::TableId,
  utils::{error, info, AtomicRef, AtomicSBox, OnceBox},
  Error, Result,
};

use super::{
  replay, AppendTicket, AtomicWriteSeq, BookingResult, LogBuffer, LogCompletion,
  LogRecordUninit, RecordEncoding, ReplayResult, SegmentBuffer, SegmentPreload,
  SyncCompletion, TxId, WALFormatVersion, WALSegment, WriteSeq, WAL_BLOCK_SIZE,
};

pub struct WALConfig {
  pub max_file_size: usize,
  pub max_buffer_size: usize,
  pub segment_expiration: Duration,
  pub segment_min_count: usize,
}
impl WALConfig {
  pub const MIN_BUFFER_SIZE: usize = WAL_BLOCK_SIZE * 3;
}

pub struct WALFailed;

struct State {
  error: OnceBox<io::ErrorKind>,
}
impl State {
  fn new() -> Self {
    Self {
      error: OnceBox::new(),
    }
  }
  fn load(&self) -> Option<io::ErrorKind> {
    self.error.get().copied()
  }
  fn is_available(&self) -> bool {
    self.load().is_none()
  }
  fn set_error(&self, err: io::ErrorKind) -> std::result::Result<(), io::ErrorKind> {
    self.error.set(err).map_err(|&err| err)
  }
}

const DEFAULT_ENCODING: RecordEncoding = RecordEncoding::Lz4;

/**
 * Lock-free, group-commit write-ahead log.
 *
 * Multiple threads append records concurrently into a shared 16KB block (LogBuffer)
 * by atomically reserving a slot via a single fetch_add. No mutex is held during
 * the write — contention is resolved only at block rotation via CAS.
 *
 * When a block fills up, the thread that crosses the threshold wins the CAS and
 * rotates to the next block (or a new segment if the current segment is full).
 * Rotated segments are fsynced asynchronously and queued for checkpoint.
 *
 * flush=true callers (commit, checkpoint) wait for all prior segment fsync to
 * complete before returning, guaranteeing durability across segment boundaries.
 */
pub struct WriteAheadLog {
  /**
   * Current log buffer.
   */
  buffer: AtomicSBox<SegmentBuffer>,

  sync_completion: Arc<SyncCompletion>,
  log_completion: LogCompletion,
  durable_write_seq: AtomicWriteSeq,

  /**
   * wal segment max size
   */
  max_len: Pointer,

  /**
   * A state of wal. If wal io fails, it switches to the failed state and requires a restart.
   */
  state: State,

  /**
   *  preload wal segment
   *  reuse synced + checkpoint complete segment
   */
  preloader: SegmentPreload,
  /**
   * preloaded data block.
   */
  allocator: PageAllocator<WAL_BLOCK_SIZE>,

  event_bus: Arc<EventBus>,
  metrics: Arc<MetricsRegistry>,
}
impl WriteAheadLog {
  async fn new(
    config: WALConfig,
    event_bus: Arc<EventBus>,
    io_pool: Arc<IOPool>,
    metrics: Arc<MetricsRegistry>,
    last_write_seq: WriteSeq,
  ) -> Result<Self> {
    let max_len = config.max_file_size / WAL_BLOCK_SIZE;

    let buffer_allocator = PageAllocator::new(config.max_buffer_size / WAL_BLOCK_SIZE);
    let max_len = max_len as Pointer;
    let preloader = SegmentPreload::new(
      max_len,
      config.segment_expiration,
      config.segment_min_count,
      io_pool,
    );
    let sync_completion = Arc::new(SyncCompletion::new());

    let buffer = SegmentBuffer::new(
      preloader.load().await.map_err(Error::IO)?,
      buffer_allocator.allocate(),
      last_write_seq,
      max_len,
      sync_completion.clone(),
      0,
      event_bus.clone(),
    );

    Ok(Self {
      preloader,
      buffer: AtomicSBox::new(buffer),
      allocator: buffer_allocator,
      sync_completion,
      log_completion: LogCompletion::new(last_write_seq),
      durable_write_seq: AtomicWriteSeq::new(last_write_seq),
      state: State::new(),
      max_len,
      event_bus,
      metrics,
    })
  }
  pub async fn init(
    config: WALConfig,
    event_bus: Arc<EventBus>,
    io_pool: Arc<IOPool>,
    metrics: Arc<MetricsRegistry>,
  ) -> Result<Self> {
    Self::new(config, event_bus, io_pool, metrics, 0).await
  }
  pub async fn replay(
    config: WALConfig,
    event_bus: Arc<EventBus>,
    io_pool: Arc<IOPool>,
    metrics: Arc<MetricsRegistry>,
    replay_version: WALFormatVersion,
  ) -> Result<(Self, ReplayResult)> {
    info!("start to replay wal segments version: {}", replay_version);

    let replay_result = replay(&io_pool, replay_version).await?;

    info!(
      "wal replay result: last_write_seq {} last_tx_id {} redo {} segments {} last snapshot {:?}",
      replay_result.last_write_seq,
      replay_result.last_tx_id,
      replay_result.redo.len(),
      replay_result.segments.len(),
      replay_result.last_snapshot,
    );
    let this = Self::new(
      config,
      event_bus,
      io_pool,
      metrics,
      replay_result.last_write_seq,
    )
    .await?;
    Ok((this, replay_result))
  }

  /**
   * Transition WAL to failed state and publish the failure.
   *
   * WAL I/O failure is terminal for this WAL instance. Later callers receive
   * `WALFailed` with the kind that caused the transition, not their own; the
   * failure event only reports that this transition happened.
   */
  fn failover(&self, err: io::ErrorKind) -> Error {
    if let Err(prev) = self.state.set_error(err) {
      return Error::WALFailed(prev);
    }

    error!("error occurs in wal: {err}");
    error!("it does not recover automatically, please drop engine and restart.");
    self.event_bus.publish(WALFailed);
    Error::WALFailed(err)
  }
  const fn handle_failover(&self) -> impl FnOnce(io::Error) -> Error + '_ {
    |err| self.failover(err.kind())
  }

  async fn append_in_block(
    &self,
    reserved: ReservedAppend,
    record: LogRecordUninit,
    flush: bool,
  ) -> io::Result<WriteSeq> {
    let ReservedAppend {
      buffer,
      ticket,
      segment,
    } = reserved;
    let pointer = buffer.get_pointer();
    let write_seq = buffer.get_write_seq_offset() + ticket.get_order() as WriteSeq;
    buffer.append_at(&record.init(write_seq), &ticket);
    if !flush {
      return Ok(write_seq);
    }

    let pending = buffer.flush_block_with(ticket, &segment, &self.allocator);
    drop(buffer);
    pending.await?;

    segment.wait_completion(pointer).await?;
    self.wait_sync(segment).await?;
    self
      .durable_write_seq
      .fetch_max(write_seq + 1, Ordering::Relaxed);
    Ok(write_seq)
  }

  async fn wait_sync(&self, buffer: AtomicRef<SegmentBuffer>) -> io::Result<()> {
    let generation = buffer.get_generation();
    let done = buffer.sync();
    drop(buffer);
    done.await?;
    self.sync_completion.wait_until(generation).await?;
    Ok(())
  }

  async fn rotate_block(
    &self,
    reserved: ReservedAppend,
    overflow: AppendTicket,
    record: LogRecordUninit,
    flush: bool,
  ) -> io::Result<WriteSeq> {
    let ReservedAppend {
      buffer,
      ticket,
      segment,
    } = reserved;

    let write_seq = buffer.get_write_seq_offset() + ticket.get_order() as WriteSeq;
    let record = record.init(write_seq);
    let (available, remain) = record.split_at(ticket.get_len());
    debug_assert_eq!(available.len(), ticket.get_len());
    debug_assert_eq!(remain.len(), overflow.get_len());

    let pointer = buffer.get_pointer() + 1;
    let mut new_page = self.allocator.allocate();
    new_page.as_page_mut().copy_from(remain, 0);

    let new_buffer =
      LogBuffer::initialized(pointer, new_page, write_seq, overflow.get_len());
    let new_buffer = segment.store_log_buffer(new_buffer);

    buffer.append_at(available, &ticket);
    buffer.flush_and_forget(ticket, &segment, &self.allocator);
    drop(buffer);

    if !flush {
      return Ok(write_seq);
    }
    let pending = new_buffer.flush_block_with(overflow, &segment, &self.allocator);
    drop(new_buffer);

    pending.await?;
    segment.wait_completion(pointer).await?;
    self.wait_sync(segment).await?;
    self
      .durable_write_seq
      .fetch_max(write_seq + 1, Ordering::Relaxed);
    Ok(write_seq)
  }

  async fn rotate_segment(&self, reserved: ReservedAppend) -> io::Result<()> {
    let ReservedAppend {
      buffer,
      ticket,
      segment,
    } = reserved;

    let notify = segment.notify_rotation();
    let pointer = buffer.get_pointer();
    let write_seq = buffer.get_write_seq_offset() + ticket.get_order() as WriteSeq;

    let new = self.preloader.load().await?;
    let replacement =
      segment.init_next(new, self.allocator.allocate(), write_seq, self.max_len);
    self.buffer.store(replacement);
    drop(notify);

    buffer.flush_and_forget(ticket, &segment, &self.allocator);
    drop(buffer);

    segment.wait_completion(pointer + 1).await?;
    segment.set_last_write_seq(write_seq);
    Ok(())
  }

  async fn append(
    &self,
    record: LogRecordUninit,
    flush: bool,
  ) -> Result<DurabilityGuard<'_>> {
    let len = record.len();
    let backoff = Backoff::new();

    loop {
      if let Some(kind) = self.state.load() {
        return Err(Error::WALFailed(kind));
      }

      let segment = self.buffer.load();
      let buffer = segment.load_log_buffer();
      let (ticket, overflow) = match buffer.reserve_append(len) {
        BookingResult::Overflow => {
          let ptr = buffer.get_pointer();
          drop(buffer);

          if ptr + 1 < self.max_len {
            drop(segment);
            backoff.snooze();
            continue;
          };
          segment.wait_rotation().await;
          continue;
        }
        BookingResult::Available(ticket) => (ticket, None),
        BookingResult::Splitted {
          available,
          overflow,
        } => (available, Some(overflow)),
      };

      let reserved = ReservedAppend::new(segment, buffer, ticket);
      let Some(overflow) = overflow else {
        let write_seq = self
          .append_in_block(reserved, record, flush)
          .await
          .map_err(self.handle_failover())?;
        return Ok(DurabilityGuard::new(&self.log_completion, write_seq));
      };
      if reserved.buffer.get_pointer() + 1 < self.max_len {
        let write_seq = self
          .rotate_block(reserved, overflow, record, flush)
          .await
          .map_err(self.handle_failover())?;
        return Ok(DurabilityGuard::new(&self.log_completion, write_seq));
      }
      self
        .rotate_segment(reserved)
        .await
        .map_err(self.handle_failover())?;
    }
  }

  async fn try_flush(&self, write_seq: WriteSeq) -> io::Result<TryFlushResult> {
    if self.durable_write_seq.load(Ordering::Relaxed) > write_seq {
      return Ok(TryFlushResult::Completed);
    }

    let segment = self.buffer.load();
    let generation = segment.get_generation();
    let segment_offset = segment.get_write_seq_offset();
    if segment_offset > write_seq {
      drop(segment);
      self.sync_completion.wait_until(generation).await?;
      self
        .durable_write_seq
        .fetch_max(segment_offset, Ordering::Relaxed);
      return Ok(TryFlushResult::Completed);
    }

    let buffer = segment.load_log_buffer();
    let ptr = buffer.get_pointer();
    let buffer_offset = buffer.get_write_seq_offset();
    let mut frontier = buffer_offset;
    let mut pending = None;

    if buffer_offset <= write_seq {
      let Some(current) = buffer.current_append() else {
        if ptr + 1 < self.max_len {
          return Ok(TryFlushResult::Spin);
        }
        drop(buffer);
        segment.wait_rotation().await;
        return Ok(TryFlushResult::Parked);
      };

      frontier = buffer_offset + current.get_order() as WriteSeq;
      pending = Some(buffer.flush_block_with(current, &segment, &self.allocator));
    }

    drop(buffer);
    if let Some(pending) = pending {
      pending.await?;
    }
    segment.wait_completion(ptr).await?;

    self.wait_sync(segment).await?;
    self
      .durable_write_seq
      .fetch_max(frontier, Ordering::Relaxed);
    Ok(TryFlushResult::Completed)
  }

  pub async fn flush_until(&self, write_seq: WriteSeq) -> Result {
    let backoff = Backoff::new();
    loop {
      if let Some(kind) = self.state.load() {
        return Err(Error::WALFailed(kind));
      }

      match self
        .try_flush(write_seq)
        .await
        .map_err(self.handle_failover())?
      {
        TryFlushResult::Spin => backoff.snooze(),
        TryFlushResult::Parked => {}
        TryFlushResult::Completed => return Ok(()),
      }
    }
  }

  pub fn completed_write_seq(&self) -> WriteSeq {
    self.log_completion.get_frontier()
  }

  pub async fn append_insert(
    &self,
    tx_id: TxId,
    table_id: TableId,
    ptr: Pointer,
    record_version: TxId,
    data: &[u8],
  ) -> Result<DurabilityGuard<'_>> {
    let record = LogRecordUninit::new_insert(
      tx_id,
      table_id,
      ptr,
      record_version,
      DEFAULT_ENCODING,
      data,
    );
    self.append(record, false).await
  }
  pub async fn append_blob_created(
    &self,
    metadata: BlobMetadata,
  ) -> Result<DurabilityGuard<'_>> {
    self
      .append(LogRecordUninit::new_blob_created(metadata), false)
      .await
  }

  pub async fn checkpoint_and_flush(
    &self,
    durable_write_seq: WriteSeq,
    current_version: TxId,
    path: PathBuf,
  ) -> Result<DurabilityGuard<'_>> {
    let record =
      LogRecordUninit::new_checkpoint(durable_write_seq, current_version, path);
    self.append(record, true).await
  }

  async fn __commit_and_flush(&self, tx_id: TxId) -> Result<DurabilityGuard<'_>> {
    self.append(LogRecordUninit::new_commit(tx_id), true).await
  }
  pub async fn commit_and_flush(&self, tx_id: TxId) -> Result<DurabilityGuard<'_>> {
    measure!(
      self.metrics.wal_commit,
      self.__commit_and_flush(tx_id).await
    )
  }

  pub fn is_available(&self) -> bool {
    self.state.is_available()
  }

  pub async unsafe fn reuse_segments(&self, segments: Vec<WALSegment>) {
    unsafe { self.preloader.reuse(segments) }.await
  }
  pub async unsafe fn expire_segments(&self) {
    unsafe { self.preloader.expire() }.await;
  }

  pub async fn close(&self) {
    self.sync_completion.drain().await;
    if !self.state.is_available() {
      return;
    }
    self.preloader.close().await;
  }
}

unsafe impl Send for WriteAheadLog {}
unsafe impl Sync for WriteAheadLog {}

struct ReservedAppend {
  segment: AtomicRef<SegmentBuffer>,
  buffer: AtomicRef<LogBuffer>,
  ticket: AppendTicket,
}
impl ReservedAppend {
  const fn new(
    segment: AtomicRef<SegmentBuffer>,
    buffer: AtomicRef<LogBuffer>,
    ticket: AppendTicket,
  ) -> Self {
    Self {
      segment,
      buffer,
      ticket,
    }
  }
}

enum TryFlushResult {
  Spin,
  Parked,
  Completed,
}

pub struct DurabilityGuard<'a> {
  completion: &'a LogCompletion,
  write_seq: WriteSeq,
}
impl<'a> DurabilityGuard<'a> {
  const fn new(completion: &'a LogCompletion, write_seq: WriteSeq) -> Self {
    Self {
      completion,
      write_seq,
    }
  }

  pub const fn get_write_seq(&self) -> WriteSeq {
    self.write_seq
  }
}
impl<'a> Drop for DurabilityGuard<'a> {
  fn drop(&mut self) {
    self.completion.complete(self.write_seq);
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/wal.rs"]
mod tests;
