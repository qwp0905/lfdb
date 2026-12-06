use std::{
  collections::HashMap,
  panic::{RefUnwindSafe, UnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::Instant,
};

use super::EngineConfig;
use crate::{
  background::{block_on, EventBus, Select},
  blob::BlobStorage,
  cache::{BlockCache, BlockCacheConfig},
  disk::{DiskBackend, IOPool, Pointer},
  maintenance::{
    initialize, open_tables, recovery, Checkpoint, CheckpointConfig, CheckpointSnapshot,
    CompactionConfig, CompactionPublished, CompactionTriggered, Compactor,
    DropTableCommitted, EventLoop, GarbageCollectionConfig, GarbageCollector,
    SnapshotFormatVersion,
  },
  manifest::{load_manifest, save_manifest, Manifest},
  metrics::{EngineMetrics, MetricsRegistry},
  mvcc::VersionController,
  page::PAGE_SIZE,
  table::{TableFormatVersion, TableHandleRef, TableId, TableMapper, META_TABLE},
  transaction::{PageRecorder, Transaction, TxOrchestrator},
  utils::{info, ToArc},
  wal::{WALConfig, WALFormatVersion, WriteAheadLog, WriteSeq, RESERVED_TX},
  Error, Result,
};

pub struct Engine {
  orchestrator: TxOrchestrator,
  event_bus: Arc<EventBus>,
  /**
   * Engine-level availability flag.
   *
   * `Engine` mainly exposes bootstrapping and transaction creation, so this flag
   * is observed at transaction creation time, but its meaning is broader: whether
   * this engine instance is still usable.
   */
  available: AtomicBool,
  metrics_registry: Arc<MetricsRegistry>,
}
impl Engine {
  async fn __bootstrap<B>(backend: B, config: &EngineConfig) -> Result<Self>
  where
    B: DiskBackend + 'static,
  {
    let st = Instant::now();
    config.validate()?;
    let metrics_registry = MetricsRegistry::new().to_arc();

    let event_bus = Arc::new(EventBus::new());

    info!("start engine");

    let io_pool =
      IOPool::with_backend(backend, config.base_path.as_ref(), metrics_registry.clone())
        .await?
        .to_arc();

    let wal_config = WALConfig {
      max_file_size: config.wal_file_size,
      max_buffer_size: config.wal_buffer_size,
      segment_expiration: config.wal_segment_expiration,
      segment_min_count: config.wal_segment_min_count,
    };
    let block_cache_config = BlockCacheConfig {
      shard_count: config.block_cache_shard_count,
      capacity: config.block_cache_memory_capacity,
      buffer_size: config.block_cache_buffer_size,
    };
    let gc_config = GarbageCollectionConfig {
      batch_size: config.gc_batch_size,
      compact_threshold: config.compaction_threshold,
      compact_min_size: config.compaction_min_size,
    };
    let compaction_config = CompactionConfig {
      batch_size: config.compaction_batch_size,
    };
    let checkpoint_config = CheckpointConfig {
      flush_factor: config.checkpoint_flush_factor,
    };

    let Some(mut manifest) = load_manifest(&io_pool).await? else {
      info!("engine initial state.");

      let (tables, metadata) = TableMapper::open_new(io_pool.clone()).await?;
      let tables = tables.to_arc();

      let wal = WriteAheadLog::init(
        wal_config,
        event_bus.clone(),
        io_pool.clone(),
        metrics_registry.clone(),
      )
      .await?
      .to_arc();

      let block_cache =
        BlockCache::open(block_cache_config, wal.clone(), metrics_registry.clone())
          .to_arc();

      let blob = BlobStorage::init(io_pool.clone(), wal.clone()).to_arc();
      let recorder = PageRecorder::new(wal.clone()).to_arc();
      let version_controller = VersionController::init(&event_bus);

      initialize(&block_cache, &tables, &recorder, &version_controller, &blob).await?;

      let manifest = Manifest::new(
        PAGE_SIZE as u32,
        metadata,
        SnapshotFormatVersion::CURRENT,
        WALFormatVersion::CURRENT,
      );
      save_manifest(&io_pool, &manifest).await?;
      io_pool.sync_dir().await?;

      let checkpoint = Checkpoint::new(
        wal.clone(),
        block_cache.clone(),
        version_controller.clone(),
        io_pool.clone(),
        blob.clone(),
        event_bus.clone(),
        metrics_registry.clone(),
        checkpoint_config,
      );

      let gc = GarbageCollector::new(
        block_cache.clone(),
        version_controller.clone(),
        recorder.clone(),
        tables.clone(),
        event_bus.clone(),
        blob.clone(),
        gc_config,
      );

      let compactor = Compactor::new(
        block_cache.clone(),
        tables.clone(),
        recorder.clone(),
        version_controller.clone(),
        wal.clone(),
        event_bus.clone(),
        blob.clone(),
        compaction_config,
      );

      let event_loop = EventLoop::new(event_bus.clone(), checkpoint, gc, compactor);
      let orchestrator = TxOrchestrator::new(
        wal,
        block_cache,
        tables,
        version_controller,
        recorder,
        blob,
        event_loop,
        io_pool,
      );

      info!("engine bootstrapped in {} secs.", st.elapsed().as_secs());
      return Ok(Self {
        orchestrator,
        event_bus,
        available: AtomicBool::new(true),
        metrics_registry,
      });
    };

    if manifest.page_size != PAGE_SIZE as u32 {
      return Err(Error::UnsupportedPageSize);
    }

    let mut tables =
      TableMapper::open_exists(io_pool.clone(), &manifest.metadata_table).await?;

    info!("trying to replay...");
    let (wal, replay) = WriteAheadLog::replay(
      wal_config,
      event_bus.clone(),
      io_pool.clone(),
      metrics_registry.clone(),
      manifest.wal_version,
    )
    .await?;
    let wal = wal.to_arc();

    let block_cache =
      BlockCache::open(block_cache_config, wal.clone(), metrics_registry.clone())
        .to_arc();

    let snapshot = match &replay.last_snapshot {
      Some(file) => {
        let mut handle = io_pool.open_scan_io(file).await?;
        CheckpointSnapshot::read_from(&mut handle, manifest.snapshot_version).await?
      }
      None => CheckpointSnapshot::empty(),
    };
    let mut blob_metadata = snapshot.blob_metadata;
    blob_metadata.extend(replay.blob_handles);
    let blob = BlobStorage::replay(blob_metadata, io_pool.clone(), wal.clone())
      .await?
      .to_arc();

    let recorder = PageRecorder::new(wal.clone()).to_arc();
    let version_controller = VersionController::replay(
      replay.last_tx_id,
      replay.started,
      replay.closed,
      snapshot.active_versions,
      snapshot.aborted_versions,
      &event_bus,
    );

    let mut max_used = HashMap::<TableId, Pointer>::new();
    // To recover table information, first replay the metadata table
    let meta_table = tables.meta_table();
    let meta_table_id = meta_table.get_id();

    async fn apply_redo(
      block_cache: &BlockCache,
      ptr: Pointer,
      data: Vec<u8>,
      write_seq: WriteSeq,
      table: TableHandleRef,
    ) -> Result {
      // SAFETY: the image is already in the replayed WAL, and redo keeps one image per
      // (table, pointer), so the block holds no other cached copy to conflict with.
      unsafe {
        block_cache
          .alloc(ptr, &table)
          .await?
          .commit_unchecked(&data, write_seq)
          .await
      }
    }

    let mut select = Select::with_capacity(replay.redo.len());

    let mut redo = HashMap::<(TableId, Pointer), (WriteSeq, Vec<u8>)>::new();
    for image in replay.redo {
      redo.insert(
        (image.table_id, image.pointer),
        (image.write_seq, image.data),
      );
    }

    for ((_, ptr), (write_seq, data)) in
      redo.extract_if(|(table_id, _), _| *table_id == meta_table_id)
    {
      max_used
        .entry(meta_table_id)
        .and_modify(|v| *v = (*v).max(ptr))
        .or_insert(ptr);
      select.push(apply_redo(
        &block_cache,
        ptr,
        data,
        write_seq,
        meta_table.clone(),
      ));
    }
    while let Some(result) = select.select().await {
      result?;
    }

    let mut handles = HashMap::new();
    let found_handles =
      open_tables(&block_cache, &tables, &version_controller, &blob).await?;
    for (table, metadata) in found_handles.handles.iter() {
      handles.insert(table.get_id(), (metadata.clone(), table.clone()));
    }
    for ((table, metadata), (c_table, c_meta)) in found_handles.in_compaction.iter() {
      handles.insert(table.get_id(), (metadata.clone(), table.clone()));
      handles.insert(c_table.get_id(), (c_meta.clone(), c_table.clone()));
    }

    for ((table_id, ptr), (write_seq, data)) in redo {
      let Some((_, handle)) = handles.get(&table_id) else {
        continue;
      };
      max_used
        .entry(table_id)
        .and_modify(|v| *v = (*v).max(ptr))
        .or_insert(ptr);
      select.push(apply_redo(
        &block_cache,
        ptr,
        data,
        write_seq,
        handle.clone(),
      ));
    }
    while let Some(result) = select.select().await {
      result?;
    }
    drop(select);

    tables
      .replay(handles.into_values(), &manifest.metadata_table)
      .await?;

    let mut retired_meta = None;
    if !meta_table.get_version().is_current() {
      info!(
        "metadata table format version has been expired. it will be updated from {} to {}",
        meta_table.get_version(),
        TableFormatVersion::CURRENT
      );

      let metadata = tables.create_metadata(META_TABLE);
      let migrated = tables.create_handle(&metadata).await?;
      Compactor::run_offline(
        &block_cache,
        &version_controller,
        &recorder,
        &blob,
        &meta_table,
        &migrated,
        compaction_config.batch_size,
      )
      .await?;
      tables.replace_meta(migrated);
      manifest.metadata_table = metadata;
      retired_meta = Some(meta_table);

      info!(
        "metadata table format version has been upgraded to {}",
        TableFormatVersion::CURRENT
      );
    }

    let tables = tables.to_arc();
    let checkpoint = Checkpoint::new(
      wal.clone(),
      block_cache.clone(),
      version_controller.clone(),
      io_pool.clone(),
      blob.clone(),
      event_bus.clone(),
      metrics_registry.clone(),
      checkpoint_config,
    );
    checkpoint.run_manually().await?;

    manifest.snapshot_version = SnapshotFormatVersion::CURRENT;
    manifest.wal_version = WALFormatVersion::CURRENT;
    save_manifest(&io_pool, &manifest).await?;

    recovery(block_cache.clone(), recorder.clone(), &tables, max_used).await?;

    let gc = GarbageCollector::new(
      block_cache.clone(),
      version_controller.clone(),
      recorder.clone(),
      tables.clone(),
      event_bus.clone(),
      blob.clone(),
      gc_config,
    );

    let compactor = Compactor::new(
      block_cache.clone(),
      tables.clone(),
      recorder.clone(),
      version_controller.clone(),
      wal.clone(),
      event_bus.clone(),
      blob.clone(),
      compaction_config,
    );

    if let Some(table) = retired_meta {
      event_bus.publish(DropTableCommitted::new(table, RESERVED_TX, 0));
    }

    let events = found_handles
      .handles
      .into_iter()
      .filter(|(_, metadata)| !metadata.get_version().is_current())
      .map(|(table, _)| CompactionTriggered::new(table));
    event_bus.batch_publish(events);

    let events =
      found_handles
        .in_compaction
        .into_iter()
        .map(|((table, _), (c_table, c_meta))| {
          CompactionPublished::new(table, c_table, c_meta)
        });
    event_bus.batch_publish(events);

    // Discard replay input WAL segments after the initial checkpoint.
    // Restart may use a different WAL segment size/configuration. Rather than
    // validating and resizing old segment files for reuse, boot removes the replayed
    // files and lets the new WAL/preload configuration create fresh segments.
    let mut select = Select::with_capacity(replay.segments.len());
    for segment in &replay.segments {
      select.push(segment.truncate());
    }
    while let Some(result) = select.select().await {
      result?;
    }

    let event_loop = EventLoop::new(event_bus.clone(), checkpoint, gc, compactor);
    let orchestrator = TxOrchestrator::new(
      wal,
      block_cache,
      tables,
      version_controller,
      recorder,
      blob,
      event_loop,
      io_pool,
    );

    info!("engine bootstrapped in {} secs.", st.elapsed().as_secs());
    Ok(Self {
      orchestrator,
      event_bus,
      available: AtomicBool::new(true),
      metrics_registry,
    })
  }
  pub fn bootstrap<B>(backend: B, config: &EngineConfig) -> Result<Self>
  where
    B: DiskBackend + 'static,
  {
    block_on(Self::__bootstrap(backend, config))
  }

  /**
   * create transaction cursor.
   */
  pub fn new_tx(&self) -> Result<Transaction<'_>> {
    if !self.available.load(Ordering::Relaxed) {
      return Err(Error::EngineUnavailable);
    }
    let Some((state, snapshot)) = self.orchestrator.start_tx() else {
      return Err(Error::EngineUnavailable);
    };
    Ok(Transaction::new(
      &self.orchestrator,
      state,
      snapshot,
      &self.event_bus,
      &self.metrics_registry,
    ))
  }

  pub fn metrics(&self) -> EngineMetrics {
    self.metrics_registry.snapshot()
  }
}

impl Drop for Engine {
  fn drop(&mut self) {
    if self.available.fetch_and(false, Ordering::Relaxed) {
      info!("engine shutdown");
      block_on(self.orchestrator.close());
    }
  }
}

unsafe impl Send for Engine {}
unsafe impl Sync for Engine {}
impl UnwindSafe for Engine {}
impl RefUnwindSafe for Engine {}
