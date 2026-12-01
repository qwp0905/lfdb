use std::{cell::Cell, io, mem::ManuallyDrop, sync::Arc};

use crossbeam_utils::Backoff;

use crate::{
  background::{create_task, AsyncTask, EventBus, OnceParker, TaskFulfiller},
  disk::Pointer,
  page::{PageAllocator, PageRef},
  utils::{AtomicRef, AtomicSBox, BatchQueue, SBox},
};

use super::{
  AppendCompletion, AppendOrder, AppendTicket, BookingResult, FsyncResult, OffsetBooking,
  SegmentGeneration, SyncCompletion, WALSegment, WriteCompletion, WriteSeq,
  WAL_BLOCK_SIZE,
};

pub struct WALSegmentRotated {
  pub last_write_seq: WriteSeq,
  pub segment: WALSegment,
}
impl WALSegmentRotated {
  const fn new(last_write_seq: WriteSeq, segment: WALSegment) -> Self {
    Self {
      last_write_seq,
      segment,
    }
  }
}

pub struct SegmentBuffer {
  log_buffer: AtomicSBox<LogBuffer>,
  segment: ManuallyDrop<WALSegment>,
  write_completion: WriteCompletion,
  sync_completion: Arc<SyncCompletion>,
  last_write_seq: Cell<Option<WriteSeq>>,
  write_seq_offset: WriteSeq,
  generation: SegmentGeneration,
  event_bus: Arc<EventBus>,
  parker: OnceParker,
}
impl SegmentBuffer {
  pub fn new(
    segment: WALSegment,
    entry: PageRef<WAL_BLOCK_SIZE>,
    write_seq_offset: WriteSeq,
    max_len: Pointer,
    sync_completion: Arc<SyncCompletion>,
    generation: SegmentGeneration,
    event_bus: Arc<EventBus>,
  ) -> Self {
    Self {
      log_buffer: AtomicSBox::new(LogBuffer::new(0, entry, write_seq_offset, 0, 0)),
      segment: ManuallyDrop::new(segment),
      write_completion: WriteCompletion::new(max_len as usize),
      sync_completion,
      last_write_seq: Cell::new(None),
      write_seq_offset,
      generation,
      event_bus,
      parker: OnceParker::new(),
    }
  }

  pub fn init_next(
    &self,
    segment: WALSegment,
    entry: PageRef<WAL_BLOCK_SIZE>,
    write_seq_offset: WriteSeq,
    max_len: Pointer,
  ) -> Self {
    Self::new(
      segment,
      entry,
      write_seq_offset,
      max_len,
      self.sync_completion.clone(),
      self.generation + 1,
      self.event_bus.clone(),
    )
  }

  pub fn set_last_write_seq(&self, write_seq: WriteSeq) {
    self.last_write_seq.set(Some(write_seq));
  }
  pub const fn get_write_seq_offset(&self) -> WriteSeq {
    self.write_seq_offset
  }

  pub fn load_log_buffer(&self) -> AtomicRef<LogBuffer> {
    self.log_buffer.load()
  }
  pub fn store_log_buffer(&self, log_buffer: LogBuffer) -> SBox<LogBuffer> {
    self.log_buffer.store_and_load(log_buffer)
  }

  pub fn wait_completion(&self, pointer: Pointer) -> io::Result<()> {
    self.write_completion.wait_until(pointer)
  }

  pub fn sync(&self) -> FsyncResult {
    self.segment.fsync()
  }

  pub const fn get_generation(&self) -> SegmentGeneration {
    self.generation
  }

  pub fn wait_rotation(&self) {
    let backoff = Backoff::new();
    while !backoff.is_completed() {
      if self.parker.is_woken() {
        return;
      }
      backoff.snooze();
    }
    self.parker.park();
  }
  pub const fn notify_rotation(&self) -> NotifyRotation<'_> {
    NotifyRotation(&self.parker)
  }
}
impl Drop for SegmentBuffer {
  fn drop(&mut self) {
    let segment = unsafe { ManuallyDrop::take(&mut self.segment) };
    // Checked before `last_write_seq` because a failed rotation never sets it, and
    // the next segment's commits would otherwise wait for this fsync forever.
    if let Some(kind) = self.write_completion.error() {
      return self.sync_completion.failover(kind);
    }
    let Some(last_write_seq) = self.last_write_seq.get() else {
      return;
    };
    self
      .sync_completion
      .register(self.generation, segment.fsync());
    self
      .event_bus
      .publish(WALSegmentRotated::new(last_write_seq, segment));
  }
}

pub struct NotifyRotation<'a>(&'a OnceParker);
impl<'a> Drop for NotifyRotation<'a> {
  fn drop(&mut self) {
    self.0.wake_all();
  }
}

pub struct BatchedWrite {
  current: AsyncTask<io::Result<()>>,
}
impl BatchedWrite {
  const fn new(current: AsyncTask<io::Result<()>>) -> Self {
    Self { current }
  }

  pub fn wait(self) -> io::Result<()> {
    self.current.wait().unwrap()
  }
}

pub struct LogBuffer {
  pointer: Pointer,
  entry: PageRef<WAL_BLOCK_SIZE>,
  reserved_offset: OffsetBooking,
  batch: BatchQueue<(AppendTicket, TaskFulfiller<io::Result<()>>)>,
  max_offset: Cell<usize>,
  append_completion: AppendCompletion,
  write_seq_offset: WriteSeq,
}
impl LogBuffer {
  fn new(
    pointer: Pointer,
    entry: PageRef<WAL_BLOCK_SIZE>,
    write_seq_offset: WriteSeq,
    offset: usize,
    order: AppendOrder,
  ) -> Self {
    Self {
      pointer,
      entry,
      reserved_offset: OffsetBooking::new(offset, order),
      batch: BatchQueue::new(),
      max_offset: Cell::new(0),
      append_completion: AppendCompletion::new(order),
      write_seq_offset,
    }
  }

  pub fn initialized(
    pointer: Pointer,
    entry: PageRef<WAL_BLOCK_SIZE>,
    write_seq_offset: WriteSeq,
    offset: usize,
  ) -> Self {
    Self::new(pointer, entry, write_seq_offset, offset, 1)
  }

  pub fn reserve_append(&self, len: usize) -> BookingResult {
    self.reserved_offset.reserve(len)
  }
  pub fn current_append(&self) -> Option<AppendTicket> {
    self.reserved_offset.current()
  }
  pub const fn get_write_seq_offset(&self) -> WriteSeq {
    self.write_seq_offset
  }
  pub fn append_at(&self, record: &[u8], ticket: &AppendTicket) {
    let page = self.entry.as_page();
    unsafe { page.copy_from_unchecked(record, ticket.get_offset()) };
    self.append_completion.complete(ticket.get_order());
  }

  pub fn flush_block_with(
    &self,
    ticket: AppendTicket,
    upstream: &SegmentBuffer,
    allocator: &PageAllocator<WAL_BLOCK_SIZE>,
  ) -> BatchedWrite {
    let (f, o) = create_task();
    let batched = BatchedWrite::new(o);

    let Some(mut occupied) = self.batch.compete((ticket, f)) else {
      return batched;
    };

    loop {
      let mut page = allocator.allocate();

      let mut max_offset = self.max_offset.get();
      let mut waiting = Vec::new();
      for (ticket, done) in occupied.drain_all() {
        self.append_completion.wait_until(ticket.get_order());
        max_offset = max_offset.max(ticket.get_len() + ticket.get_offset());
        waiting.push(done);
      }
      self.max_offset.set(max_offset);

      page
        .as_page_mut()
        .copy_from(self.entry.as_page().range(0..max_offset), 0);

      // SAFETY: the callback owns `page` until the write completes.
      let static_ref = unsafe { page.as_page().into_static() };
      upstream
        .segment
        .submit_write(self.pointer, static_ref, create_cb(waiting, page));
      let Some(next) = occupied.release() else {
        return batched;
      };
      occupied = next;
    }
  }

  pub fn flush_and_forget(
    &self,
    ticket: AppendTicket,
    upstream: &SegmentBuffer,
    allocator: &PageAllocator<WAL_BLOCK_SIZE>,
  ) {
    debug_assert_eq!(ticket.get_offset() + ticket.get_len(), WAL_BLOCK_SIZE);
    let batch = self.flush_block_with(ticket, upstream, allocator);
    upstream.write_completion.register(self.pointer, batch);
  }

  pub const fn get_pointer(&self) -> Pointer {
    self.pointer
  }
}

const fn create_cb(
  waiting: Vec<TaskFulfiller<io::Result<()>>>,
  page: PageRef<WAL_BLOCK_SIZE>,
) -> impl FnOnce(io::Result<()>) {
  move |result| {
    drop(page);
    let result = result.map_err(|err| err.kind());
    for done in waiting {
      done.fulfill(result.map_err(io::Error::from));
    }
  }
}
