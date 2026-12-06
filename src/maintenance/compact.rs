use std::{
  cell::{Cell, UnsafeCell},
  collections::LinkedList,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
};

use super::DropTableCommitted;
use crate::{
  background::{binding_events, EventBus, OwnedSubscription, SharedSubscription},
  blob::BlobStorage,
  btree::{
    BTreeIndex, CreatablePolicy, GetResult, ReadonlyPolicy, ResolvedConflict,
    Snapshotter, WritablePolicy,
  },
  cache::{BlockCache, WritableSlot},
  disk::Pointer,
  mvcc::{TxSnapshot, TxState, VersionController},
  objects::{Serializable, StaticKey},
  table::{TableHandleRef, TableMapper, TableMetadata, TableMetadataView, TableNameRef},
  transaction::PageRecorder,
  utils::{error, info, trace, warn, MpscQueue},
  wal::{TxId, WALFailed, WriteAheadLog, RESERVED_TX},
  Error, Result,
};

/**
 * Minimal local transaction used by compaction metadata updates.
 *
 * Compaction needs real transaction boundaries for metadata writes: visibility,
 * WAL commit/abort, page recording, and rollback marking. It does not need the
 * full user-facing transaction orchestrator, and this code runs on the single
 * compaction worker, so `MiniTx` keeps only the local pieces required for those
 * internal writes.
 */
struct MiniTx<'a> {
  state: TxState<'a>,
  snapshot: TxSnapshot<'a>,
  block_cache: &'a BlockCache,
  version_controller: &'a VersionController,
  recorder: &'a PageRecorder,
  wal: &'a WriteAheadLog,
  blob: &'a BlobStorage,
  committed: Cell<bool>,
  modified: Cell<bool>,
}
impl<'a> MiniTx<'a> {
  fn start(
    version_controller: &'a VersionController,
    wal: &'a WriteAheadLog,
    block_cache: &'a BlockCache,
    recorder: &'a PageRecorder,
    blob: &'a BlobStorage,
  ) -> Result<Self> {
    let Some((snapshot, state)) = version_controller.new_transaction() else {
      return Err(Error::EngineUnavailable);
    };
    Ok(Self {
      state,
      snapshot,
      block_cache,
      recorder,
      version_controller,
      wal,
      blob,
      committed: Cell::new(false),
      modified: Cell::new(false),
    })
  }

  fn abort(&mut self) -> Result {
    if self.committed.get() {
      return Ok(());
    }

    if self.modified.get() {
      self.version_controller.set_abort(self.state.get_id());
    }
    self.committed.set(true);
    self.state.deactive();
    Ok(())
  }

  async fn commit(&mut self) -> Result {
    if self.committed.get() {
      return Ok(());
    }
    let mut _guard = None;
    if self.modified.get() {
      _guard = Some(self.wal.commit_and_flush(self.state.get_id()).await?);
    }
    self.state.deactive();
    self.committed.set(true);
    Ok(())
  }
}
impl<'a> Drop for MiniTx<'a> {
  fn drop(&mut self) {
    let _ = self.abort();
  }
}
unsafe impl<'a> Sync for MiniTx<'a> {}

impl<'a> ReadonlyPolicy for MiniTx<'a> {
  async fn fetch_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> Result<crate::cache::CachedSlot<'_>> {
    self.block_cache.read(pointer, table).await
  }
  fn is_aborted(&self, owner: TxId) -> bool {
    self.snapshot.is_aborted(owner)
  }
  fn is_owned(&self, owner: TxId) -> bool {
    self.state.get_id() == owner
  }
  fn is_within(&self, version: TxId) -> bool {
    self.snapshot.is_within(version)
  }
  fn is_active(&self, owner: TxId) -> bool {
    self.snapshot.is_active(&owner)
  }
  async fn read_blob(
    &self,
    blob_id: crate::blob::BlobId,
    offset: crate::blob::BlobOffset,
    len: crate::blob::BlobLen,
  ) -> Result<crate::page::AlignedBuf> {
    let blob = self
      .blob
      .get(blob_id)
      .await
      .unwrap_or_else(|| unreachable!("blob id {blob_id} must exists"));
    blob.read_at(offset, len).await
  }
}
impl<'a> WritablePolicy for MiniTx<'a> {
  async fn commit_write<T: Serializable>(
    &self,
    slot: WritableSlot<'_>,
    data: &T,
    table: &TableHandleRef,
  ) -> Result {
    self
      .recorder
      .serialize_and_log(
        self.state.get_id(),
        table.get_id(),
        self.current_version(),
        slot,
        data,
      )
      .await?;
    self.modified.set(true);
    Ok(())
  }

  async fn alloc_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> Result<crate::cache::WritableSlot<'_>> {
    self.block_cache.alloc(pointer, table).await
  }
  async fn write_blob(&self, data: Vec<u8>) -> Result<crate::blob::BlobAppendGuard<'_>> {
    self.blob.append(data).await
  }
}
impl<'a> CreatablePolicy for MiniTx<'a> {
  fn current_owner(&self) -> TxId {
    self.state.get_id()
  }
  fn current_version(&self) -> TxId {
    self.state.current_version()
  }
  /**
   * Since the MiniTx is a background transaction,
   * it treats conflicts as deadlocks and immediately terminates the insert operation.
   */
  async fn resolve_conflict(&self, _: TxId) -> ResolvedConflict {
    ResolvedConflict::DeadLock
  }
}

/**
 * Read policy for copying records from the old table during compaction.
 *
 * Compaction copies blob references, not blob bytes. Any attempt to materialize
 * blob contents through this policy means the compaction path crossed the wrong
 * boundary and should panic.
 */
#[derive(Clone)]
struct CompactionReadPolicy {
  block_cache: Arc<BlockCache>,
  version_controller: Arc<VersionController>,
}
impl CompactionReadPolicy {
  const fn new(
    block_cache: Arc<BlockCache>,
    version_controller: Arc<VersionController>,
  ) -> Self {
    Self {
      block_cache,
      version_controller,
    }
  }
}
impl ReadonlyPolicy for CompactionReadPolicy {
  fn is_aborted(&self, owner: TxId) -> bool {
    self.version_controller.is_aborted(owner)
  }
  fn is_owned(&self, _: TxId) -> bool {
    false
  }
  fn is_within(&self, _: TxId) -> bool {
    true
  }
  fn is_active(&self, _: TxId) -> bool {
    false
  }
  async fn fetch_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> Result<crate::cache::CachedSlot<'_>> {
    self.block_cache.read(pointer, table).await
  }
  async fn read_blob(
    &self,
    _: crate::blob::BlobId,
    _: crate::blob::BlobOffset,
    _: crate::blob::BlobLen,
  ) -> Result<crate::page::AlignedBuf> {
    unreachable!()
  }
}

struct CompactionWritePolicy {
  block_cache: Arc<BlockCache>,
  version_controller: Arc<VersionController>,
  recorder: Arc<PageRecorder>,
  blob: Arc<BlobStorage>,
}
impl CompactionWritePolicy {
  const fn new(
    block_cache: Arc<BlockCache>,
    version_controller: Arc<VersionController>,
    recorder: Arc<PageRecorder>,
    blob: Arc<BlobStorage>,
  ) -> Self {
    Self {
      block_cache,
      version_controller,
      recorder,
      blob,
    }
  }
}
impl ReadonlyPolicy for CompactionWritePolicy {
  async fn fetch_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> Result<crate::cache::CachedSlot<'_>> {
    self.block_cache.read(pointer, table).await
  }
  fn is_aborted(&self, owner: TxId) -> bool {
    self.version_controller.is_aborted(owner)
  }
  fn is_owned(&self, _: TxId) -> bool {
    false
  }
  fn is_within(&self, _: TxId) -> bool {
    true
  }
  fn is_active(&self, _: TxId) -> bool {
    false
  }
  async fn read_blob(
    &self,
    blob_id: crate::blob::BlobId,
    offset: crate::blob::BlobOffset,
    len: crate::blob::BlobLen,
  ) -> Result<crate::page::AlignedBuf> {
    let blob = self
      .blob
      .get(blob_id)
      .await
      .unwrap_or_else(|| unreachable!("blob id {blob_id} must exists"));
    blob.read_at(offset, len).await
  }
}
impl WritablePolicy for CompactionWritePolicy {
  /**
   * Snapshot-copy writes use the reserved transaction id.
   *
   * Copying records into the compacted segment is an engine-owned background
   * write and is not rolled back. The metadata transitions around that segment are
   * still committed through `MiniTx`; the copied pages themselves are written as
   * non-abortable reserved-transaction records.
   */
  async fn commit_write<T: Serializable>(
    &self,
    slot: WritableSlot<'_>,
    data: &T,
    table: &TableHandleRef,
  ) -> Result {
    self
      .recorder
      .serialize_and_log(RESERVED_TX, table.get_id(), RESERVED_TX, slot, data)
      .await
  }

  async fn alloc_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> Result<crate::cache::WritableSlot<'_>> {
    self.block_cache.alloc(pointer, table).await
  }
  async fn write_blob(&self, data: Vec<u8>) -> Result<crate::blob::BlobAppendGuard<'_>> {
    self.blob.append(data).await
  }
}

async fn apply_snapshot_once(
  index: &BTreeIndex<CompactionWritePolicy>,
  snapshotter: &mut Snapshotter<CompactionReadPolicy>,
  new_table: &TableHandleRef,
  resume_from: &mut Option<StaticKey>,
  batch_size: usize,
) -> Result {
  let mut bulk = Vec::with_capacity(batch_size);
  let mut start = None;
  for _ in 0..batch_size {
    let Some(snapshot) = snapshotter.next_snapshot().await? else {
      break;
    };
    start.get_or_insert_with(|| snapshot.key.clone());
    bulk.push(snapshot);
  }
  if let Some(key) = start {
    *resume_from = Some(key.to_vec());
  };
  let _guard = new_table.free().protect();
  index.apply_snapshot_bulk(bulk, new_table).await
}

pub struct CompactionCommitted {
  old: TableHandleRef,
  new: TableHandleRef,
  metadata: TableMetadata,
  commit_version: TxId,
}
impl CompactionCommitted {
  pub const fn new(
    old: TableHandleRef,
    new: TableHandleRef,
    metadata: TableMetadata,
    commit_version: TxId,
  ) -> Self {
    Self {
      old,
      new,
      metadata,
      commit_version,
    }
  }
}

enum CompactTask {
  Committed(CompactionCommitted),
  New(CompactionTriggered),
}

pub struct CompactionTriggered {
  old: TableHandleRef,
}
impl CompactionTriggered {
  pub const fn new(old: TableHandleRef) -> Self {
    Self { old }
  }
}

/**
 * Resume a compaction whose metadata publication already happened.
 *
 * Runtime triggers must first publish the old/new table-segment pair and wait
 * for that publication to become globally visible. A `CompactionPublished` event
 * represents a compaction that has already passed that publication boundary, so
 * it can be queued directly for copy progress.
 */
pub struct CompactionPublished {
  old: TableHandleRef,
  new: TableHandleRef,
  metadata: TableMetadata,
}
impl CompactionPublished {
  pub const fn new(
    old: TableHandleRef,
    new: TableHandleRef,
    metadata: TableMetadata,
  ) -> Self {
    Self { old, new, metadata }
  }
}

pub struct CompactionConfig {
  pub batch_size: usize,
}

struct CompactionWorker {
  block_cache: Arc<BlockCache>,
  version_controller: Arc<VersionController>,
  wal: Arc<WriteAheadLog>,
  recorder: Arc<PageRecorder>,
  blob: Arc<BlobStorage>,
  tables: Arc<TableMapper>,
  meta_table: TableHandleRef,
  event_bus: Arc<EventBus>,
  old_index: BTreeIndex<CompactionReadPolicy>,
  new_index: BTreeIndex<CompactionWritePolicy>,
}
impl CompactionWorker {
  fn new(
    block_cache: Arc<BlockCache>,
    version_controller: Arc<VersionController>,
    wal: Arc<WriteAheadLog>,
    recorder: Arc<PageRecorder>,
    blob: Arc<BlobStorage>,
    tables: Arc<TableMapper>,
    meta_table: TableHandleRef,
    event_bus: Arc<EventBus>,
  ) -> Self {
    let old_index = BTreeIndex::new(CompactionReadPolicy::new(
      block_cache.clone(),
      version_controller.clone(),
    ));
    let new_index = BTreeIndex::new(CompactionWritePolicy::new(
      block_cache.clone(),
      version_controller.clone(),
      recorder.clone(),
      blob.clone(),
    ));
    Self {
      block_cache,
      version_controller,
      wal,
      recorder,
      blob,
      tables,
      meta_table,
      old_index,
      new_index,
      event_bus,
    }
  }

  fn create_tx(&self) -> Result<MiniTx<'_>> {
    MiniTx::start(
      &self.version_controller,
      &self.wal,
      &self.block_cache,
      &self.recorder,
      &self.blob,
    )
  }

  /**
   * Finish compaction by removing the compaction marker from metadata.
   *
   * After this commit, the logical table is represented only by the compacted
   * segment. The returned transaction id/version are used to defer physical
   * removal of the old segment until that metadata transition is visible to all
   * active transactions.
   */
  async fn remove_compaction(
    &self,
    table_metadata: &TableMetadata,
  ) -> Result<Option<(TxId, TxId)>> {
    let mut tx = self.create_tx()?;
    let index = BTreeIndex::new(&tx);

    let table_name = table_metadata.get_name();
    if !index
      .contains(table_name.as_bytes(), &self.meta_table)
      .await?
    {
      warn!("table {table_name} already dropped.");
      return Ok(None);
    }

    if let Err(err) = index
      .insert_if_matched(
        table_name.as_bytes(),
        table_metadata.to_vec(),
        &self.meta_table,
      )
      .await
    {
      if matches!(err, Error::WriteConflict) {
        warn!("table {table_name} already dropped.");
        return Ok(None);
      }
      return Err(err);
    };

    tx.commit().await?;
    Ok(Some((tx.state.get_id(), tx.current_version())))
  }

  /**
   * Check whether the logical table still exists before continuing compaction.
   *
   * Compaction can race with table drop. The compactor only needs to know whether
   * the logical table is still present in metadata; if it has been removed, the
   * in-progress compaction can be abandoned.
   */
  async fn check_compaction(&self, table_name: TableNameRef<'_>) -> Result<bool> {
    let tx = self.create_tx()?;
    BTreeIndex::new(&tx)
      .contains(table_name.as_bytes(), &self.meta_table)
      .await
  }

  /**
   * Start compaction by publishing the new physical table segment in metadata.
   *
   * The metadata entry is the durable compaction state for the logical table. Once
   * this update commits, the logical table is represented by the old segment plus
   * the new compaction segment, and transactions can route through that state.
   */
  async fn create_compaction(
    &self,
    table_name: TableNameRef<'_>,
  ) -> Result<Option<(TableHandleRef, TxId, TableMetadata)>> {
    let mut tx = self.create_tx()?;
    let index = BTreeIndex::new(&tx);

    let GetResult::Present(bytes) =
      index.get(table_name.as_bytes(), &self.meta_table).await?
    else {
      return Ok(None);
    };

    let metadata = TableMetadataView::from_bytes(&bytes)?;
    if metadata.get_compaction_id().is_some() {
      trace!("table {table_name} compacting skipped since already compacted.");
      return Ok(None);
    }

    info!("table {table_name} compacting triggered.");
    let table_meta = self.tables.create_metadata(table_name);
    let mut metadata = metadata.into_owned();
    metadata.set_compaction(&table_meta);

    if let Err(err) = index
      .insert_if_matched(table_name.as_bytes(), metadata.to_vec(), &self.meta_table)
      .await
    {
      if matches!(err, Error::WriteConflict) {
        info!("table {table_name} already set compaction state");
        return Ok(None);
      }
      return Err(err);
    };

    let new_table = self.tables.create_handle(&table_meta).await?;
    if let Err(err) = index.initialize(&new_table).await {
      let event = DropTableCommitted::new(new_table, tx.current_owner(), 0);
      self.event_bus.publish(event);
      return Err(err);
    };
    self.tables.insert(new_table.clone());
    if let Err(err) = tx.commit().await {
      self.tables.remove(new_table.get_id());
      let event = DropTableCommitted::new(new_table, tx.current_owner(), 0);
      self.event_bus.publish(event);
      return Err(err);
    };

    Ok(Some((new_table, tx.current_version(), table_meta)))
  }

  async fn finalize_cycle(
    &self,
    cycle: &mut CompactionCycle,
    batch_size: usize,
  ) -> Result {
    if !self.check_compaction(cycle.metadata.get_name()).await? {
      return Ok(());
    }

    let (Some(_t_old), Some(_t_new)) = (cycle.old.try_pin(), cycle.new.try_pin()) else {
      return Ok(());
    };

    let mut snapshotter = match cycle.snapshotter.take() {
      Some(v) => v,
      None => self
        .old_index
        .snapshot_from(&cycle.old, cycle.resume_key.as_deref()),
    };

    while !snapshotter.is_done() {
      apply_snapshot_once(
        &self.new_index,
        &mut snapshotter,
        &cycle.new,
        &mut None,
        batch_size,
      )
      .await?;
    }
    self.remove_compaction(&cycle.metadata).await?;
    Ok(())
  }

  async fn execute(
    &self,
    current: &mut CompactionCycle,
    batch_size: usize,
  ) -> Result<bool> {
    let (Some(_t_old), Some(_t_new)) = (current.old.try_pin(), current.new.try_pin())
    else {
      return Ok(true);
    };

    let Some(snapshotter) = &mut current.snapshotter else {
      info!(
        "table {} compaction start to create snapshot.",
        current.metadata.get_name()
      );
      current.snapshotter = Some(
        self
          .old_index
          .snapshot_from(&current.old, current.resume_key.as_deref()),
      );
      return Ok(false);
    };

    if snapshotter.is_done() {
      let Some((owner, version)) = self.remove_compaction(&current.metadata).await?
      else {
        return Ok(true);
      };
      info!(
        "table {} compacting copied record complete.",
        current.metadata.get_name()
      );
      self.event_bus.publish(DropTableCommitted::new(
        current.old.clone(),
        owner,
        version,
      ));
      return Ok(true);
    };

    if !self.check_compaction(current.metadata.get_name()).await? {
      warn!("table {} already dropped.", current.metadata.get_name());
      return Ok(true);
    }
    let Err(err) = apply_snapshot_once(
      &self.new_index,
      snapshotter,
      &current.new,
      &mut current.resume_key,
      batch_size,
    )
    .await
    else {
      return Ok(false);
    };
    current.snapshotter = None;
    Err(err)
  }

  async fn run_tick(
    &self,
    incoming: &MpscQueue<CompactTask>,
    in_progress: &MpscQueue<CompactionCycle>,
    cycle: &mut Option<CompactionCycle>,
    batch_size: usize,
    waiting_publish: &mut LinkedList<(
      TableHandleRef,
      TableHandleRef,
      TableMetadata,
      TxId,
    )>,
  ) -> Result {
    while let Some(task) = unsafe { incoming.pop() } {
      match task {
        CompactTask::Committed(committed) => waiting_publish.push_back((
          committed.old,
          committed.new,
          committed.metadata,
          committed.commit_version,
        )),
        CompactTask::New(trigger) => {
          let old = &trigger.old;
          let table_name = old.get_name();
          match self.create_compaction(table_name).await {
            Ok(Some((new_table, wait_until, metadata))) => {
              info!("table {table_name} compacting wait until another tx close.");
              waiting_publish.push_back((old.clone(), new_table, metadata, wait_until));
            }
            Ok(None) => continue,
            Err(err) => {
              incoming.push(CompactTask::New(trigger));
              return Err(err);
            }
          };
        }
      }
    }

    let min_version = self.version_controller.min_version();
    for (old, new, metadata, _) in
      waiting_publish.extract_if(|(_, _, _, v)| min_version >= *v)
    {
      in_progress.push(CompactionCycle::new(old, new, metadata));
    }

    if cycle.is_none() {
      *cycle = unsafe { in_progress.pop() };
    }
    let Some(current) = cycle.as_mut() else {
      return Ok(());
    };
    if self.execute(current, batch_size).await? {
      *cycle = None;
    }
    Ok(())
  }
}

pub struct Compactor {
  incoming: MpscQueue<CompactTask>,
  in_progress: MpscQueue<CompactionCycle>,
  cycle: UnsafeCell<Option<CompactionCycle>>,
  /**
   * Wait until the compaction metadata publication is globally visible.
   * `waiting_publish` holds compactions whose metadata update has committed, but
   * may still be invisible to transactions that were already active. Once the
   * commit version is below the global minimum visible version, future access can
   * observe the old/new table-segment pair from metadata.
   */
  waiting_publish:
    UnsafeCell<LinkedList<(TableHandleRef, TableHandleRef, TableMetadata, TxId)>>,
  worker: CompactionWorker,
  failed: AtomicBool,
  batch_size: usize,
}
impl Compactor {
  pub fn new(
    block_cache: Arc<BlockCache>,
    tables: Arc<TableMapper>,
    recorder: Arc<PageRecorder>,
    version_controller: Arc<VersionController>,
    wal: Arc<WriteAheadLog>,
    event_bus: Arc<EventBus>,
    blob: Arc<BlobStorage>,
    config: CompactionConfig,
  ) -> Arc<Self> {
    let meta_table = tables.meta_table();
    let worker = CompactionWorker::new(
      block_cache,
      version_controller,
      wal,
      recorder,
      blob,
      tables,
      meta_table,
      event_bus.clone(),
    );

    let this = Arc::new(Self {
      incoming: MpscQueue::new(),
      in_progress: MpscQueue::new(),
      cycle: UnsafeCell::new(None),
      waiting_publish: UnsafeCell::new(LinkedList::new()),
      worker,
      failed: AtomicBool::new(false),
      batch_size: config.batch_size,
    });
    event_bus.register(&this);
    this
  }

  pub async fn run_offline(
    block_cache: &Arc<BlockCache>,
    version_controller: &Arc<VersionController>,
    recorder: &Arc<PageRecorder>,
    blob: &Arc<BlobStorage>,
    old: &TableHandleRef,
    new: &TableHandleRef,
    batch_size: usize,
  ) -> Result {
    let old_index = BTreeIndex::new(CompactionReadPolicy::new(
      block_cache.clone(),
      version_controller.clone(),
    ));
    let new_index = BTreeIndex::new(CompactionWritePolicy::new(
      block_cache.clone(),
      version_controller.clone(),
      recorder.clone(),
      blob.clone(),
    ));
    new_index.initialize(new).await?;

    let mut snapshotter = old_index.snapshot_from(old, None);
    while !snapshotter.is_done() {
      apply_snapshot_once(&new_index, &mut snapshotter, new, &mut None, batch_size)
        .await?;
    }
    Ok(())
  }

  /**
   * Stop compaction immediately after WAL failure.
   *
   * WAL write failure makes the engine unavailable because durability can no
   * longer be guaranteed. Compaction is a write path and records metadata/table
   * changes through WAL, so it must not continue once a `WALFailed` event is
   * observed.
   */
  pub async fn close(&self) -> Result {
    if !self.worker.wal.is_available() {
      return Ok(());
    }
    if self.failed.fetch_or(true, Ordering::Relaxed) {
      return Ok(());
    }

    let mut cycle = unsafe { &mut *self.cycle.get() }.take();
    if self.in_progress.is_empty() && cycle.is_none() {
      return Ok(());
    }

    warn!(
      "compaction in progress {} count left.",
      self.in_progress.len()
    );

    while let Some(mut cycle) = cycle.take().or_else(|| unsafe { self.in_progress.pop() })
    {
      self
        .worker
        .finalize_cycle(&mut cycle, self.batch_size)
        .await?;
    }
    Ok(())
  }

  pub async unsafe fn run_tick(&self) {
    if self.failed.load(Ordering::Relaxed) {
      return;
    }
    let Err(err) = self
      .worker
      .run_tick(
        &self.incoming,
        &self.in_progress,
        unsafe { &mut *self.cycle.get() },
        self.batch_size,
        unsafe { &mut *self.waiting_publish.get() },
      )
      .await
    else {
      return;
    };
    if !matches!(err, Error::IO(_) | Error::WALFailed(_)) {
      panic!("{err}");
    }
    error!("compaction failed: {err}");
  }
}
// SAFETY: `cycle` and `waiting_publish` are touched only by `run_tick`, which the
// event loop calls from its own thread, and by `close`, which runs after the loop
// has stopped.
unsafe impl Sync for Compactor {}

impl OwnedSubscription<CompactionCommitted> for Compactor {
  fn handle(&self, event: CompactionCommitted) {
    self.incoming.push(CompactTask::Committed(event));
  }
}
impl OwnedSubscription<CompactionTriggered> for Compactor {
  fn handle(&self, event: CompactionTriggered) {
    self.incoming.push(CompactTask::New(event))
  }
}
impl OwnedSubscription<CompactionPublished> for Compactor {
  fn handle(&self, event: CompactionPublished) {
    self
      .in_progress
      .push(CompactionCycle::new(event.old, event.new, event.metadata))
  }
}
impl SharedSubscription<WALFailed> for Compactor {
  fn handle(&self, _: Arc<WALFailed>) {
    error!("compactor stopped since wal failure detected.");
    self.failed.store(true, Ordering::Relaxed);
  }
}
binding_events!(Compactor {
  owned: [
    CompactionCommitted,
    CompactionTriggered,
    CompactionPublished
  ],
  shared: [WALFailed]
});

/**
 * The active cycle is kept on `Compactor` rather than inside a tick, so `close`
 * can take over the same cycle after the event loop stops and finish it
 * synchronously.
 */
struct CompactionCycle {
  old: TableHandleRef,
  new: TableHandleRef,
  metadata: TableMetadata,
  snapshotter: Option<Snapshotter<CompactionReadPolicy>>,
  resume_key: Option<StaticKey>,
}
impl CompactionCycle {
  const fn new(
    old: TableHandleRef,
    new: TableHandleRef,
    metadata: TableMetadata,
  ) -> Self {
    Self {
      old,
      new,
      metadata,
      snapshotter: None,
      resume_key: None,
    }
  }
}
