use std::{
  collections::HashSet,
  path::PathBuf,
  sync::{atomic::Ordering, Arc, RwLock},
};

use super::{
  AtomicTableId, TableHandle, TableHandleRef, TableId, TableMetadata, TableNameRef,
  META_TABLE,
};
use crate::{
  cache::ShrinkMap,
  disk::{BlockIOHandle, IOPool},
  utils::{uuid_simple, ShortenedRwLock},
  Result,
};

const FILE_EXT: &str = "db";

pub const META_TABLE_ID: TableId = 0;

fn to_path(table_name: TableNameRef) -> PathBuf {
  // Keep the logical table name in the filename for readability, but use a UUID
  // for uniqueness because one logical table may produce multiple backing files.
  PathBuf::from(format!("{table_name}_{}", uuid_simple())).with_extension(FILE_EXT)
}

/**
 * Runtime registry for opened table segments.
 *
 * Historically this type mapped table names to table handles, hence the name.
 * That responsibility has moved elsewhere; today it mainly owns the metadata
 * table handle, tracks opened table handles by id, allocates new table metadata,
 * and reconciles table files during replay.
 */
pub struct TableMapper {
  open_handles: RwLock<ShrinkMap<TableId, TableHandleRef>>,
  metadata: TableHandleRef,
  io_pool: Arc<IOPool>,
  last_table_id: AtomicTableId,
}
impl TableMapper {
  pub async fn open_new(io_pool: Arc<IOPool>) -> Result<(Self, TableMetadata)> {
    let filename = to_path(META_TABLE);
    let disk = BlockIOHandle::new(io_pool.open_dynamic_sized(&filename).await?);
    let init = TableMetadata::new(META_TABLE_ID, META_TABLE.into_owned(), filename);
    let metadata = TableHandle::new(&init, disk);
    Ok((
      Self {
        open_handles: Default::default(),
        metadata: Arc::new(metadata),
        io_pool,
        last_table_id: AtomicTableId::new(META_TABLE_ID + 1),
      },
      init,
    ))
  }
  pub async fn open_exists(io_pool: Arc<IOPool>, init: &TableMetadata) -> Result<Self> {
    let disk = BlockIOHandle::new(io_pool.open_dynamic_sized(init.get_filename()).await?);
    let metadata = TableHandle::new(init, disk);
    Ok(Self {
      open_handles: Default::default(),
      metadata: Arc::new(metadata),
      io_pool,
      last_table_id: AtomicTableId::new(init.get_id() + 1),
    })
  }

  pub async fn create_handle(
    &self,
    table_meta: &TableMetadata,
  ) -> Result<TableHandleRef> {
    let io = self
      .io_pool
      .open_dynamic_sized(table_meta.get_filename())
      .await?;
    let handle = BlockIOHandle::new(io);
    Ok(Arc::new(TableHandle::new(table_meta, handle)))
  }

  /**
   * Rebuild the open table registry from replay results.
   *
   * The caller decides which table metadata entries are live and passes their
   * opened handles here. `TableMapper` simply registers every supplied handle,
   * advances the next table id, and removes `.db` files in the base directory that
   * were not supplied by the replay result.
   */
  pub async fn replay<Iter: Iterator<Item = (TableMetadata, TableHandleRef)>>(
    &self,
    iter: Iter,
    metadata: &TableMetadata,
  ) -> Result {
    let mut exists = HashSet::new();
    for entry in self.io_pool.read_dir()? {
      let filename = PathBuf::from(entry.file_name());
      if filename.extension().is_none_or(|ext| ext != FILE_EXT) {
        continue;
      }
      if metadata.get_filename() == filename {
        continue;
      }
      exists.insert(filename);
    }

    for (metadata, table) in iter {
      exists.remove(metadata.get_filename());
      let id = metadata.get_id();
      self.last_table_id.fetch_max(id + 1, Ordering::Relaxed);
      self.open_handles.wl().insert(id, table);
    }

    for filename in exists {
      self.io_pool.truncate(&filename).await?;
    }
    Ok(())
  }

  pub fn get(&self, id: TableId) -> Option<TableHandleRef> {
    self.open_handles.rl().get(&id).cloned()
  }

  pub fn insert(&self, handle: TableHandleRef) {
    self.open_handles.wl().insert(handle.get_id(), handle);
  }
  pub fn remove(&self, id: TableId) {
    self.open_handles.wl().remove(&id);
  }

  /**
   * Allocate a fresh table metadata record.
   *
   * This atomically reserves the next table id and pairs it with a newly generated
   * backing filename. Persisting the metadata is the caller's responsibility.
   */
  pub fn create_metadata(&self, name: TableNameRef) -> TableMetadata {
    let id = self.last_table_id.fetch_add(1, Ordering::Relaxed);
    let path = to_path(name);
    TableMetadata::new(id, name.into_owned(), path)
  }

  pub fn meta_table(&self) -> TableHandleRef {
    self.metadata.clone()
  }
  pub fn replace_meta(&mut self, handle: TableHandleRef) {
    self.metadata = handle;
  }
  pub fn meta_table_id(&self) -> TableId {
    self.metadata.get_id()
  }

  /**
   * Return every table handle known to the registry, including the metadata table.
   */
  pub fn get_all(&self) -> Vec<TableHandleRef> {
    self
      .open_handles
      .rl()
      .values()
      .cloned()
      .chain([self.metadata.clone()])
      .collect()
  }
}
