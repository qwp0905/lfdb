use std::future::Future;

use crate::{
  blob::{BlobAppendGuard, BlobId, BlobLen, BlobOffset},
  cache::{CachedSlot, WritableSlot},
  disk::Pointer,
  objects::Serializable,
  page::AlignedBuf,
  table::TableHandleRef,
  wal::TxId,
  Result,
};

/**
 * Read-only capabilities required by cursor traversal.
 *
 * This keeps B-tree/object logic independent from concrete transaction, cache,
 * and blob-storage implementations. A read policy answers MVCC visibility
 * questions and provides access to cached pages and blob values.
 */
pub trait ReadonlyPolicy {
  fn is_aborted(&self, owner: TxId) -> bool;
  fn is_owned(&self, owner: TxId) -> bool;
  fn is_within(&self, version: TxId) -> bool;
  fn is_active(&self, owner: TxId) -> bool;
  fn read_blob(
    &self,
    blob_id: BlobId,
    offset: BlobOffset,
    len: BlobLen,
  ) -> impl Future<Output = Result<AlignedBuf>> + Send;

  fn fetch_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> impl Future<Output = Result<CachedSlot<'_>>> + Send;

  /**
   * Common MVCC visibility rule shared by all read policies. Implementations
   * provide the primitive state checks; the composition is kept here so every
   * cursor read follows the same rule.
   */
  fn is_visible(&self, owner: TxId, version: TxId) -> bool {
    if self.is_owned(owner) {
      return true;
    }
    self.is_within(version) && !self.is_active(owner) && !self.is_aborted(owner)
  }
}
impl<Policy: ReadonlyPolicy> ReadonlyPolicy for &Policy {
  fn is_aborted(&self, owner: TxId) -> bool {
    (*self).is_aborted(owner)
  }
  fn is_owned(&self, owner: TxId) -> bool {
    (*self).is_owned(owner)
  }
  fn is_within(&self, version: TxId) -> bool {
    (*self).is_within(version)
  }
  fn is_active(&self, owner: TxId) -> bool {
    (*self).is_active(owner)
  }
  fn fetch_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> impl Future<Output = Result<CachedSlot<'_>>> + Send {
    (*self).fetch_slot(pointer, table)
  }
  fn read_blob(
    &self,
    blob_id: BlobId,
    offset: BlobOffset,
    len: BlobLen,
  ) -> impl Future<Output = Result<AlignedBuf>> + Send {
    (*self).read_blob(blob_id, offset, len)
  }
}

/**
 * Write capabilities required by page mutation.
 *
 * Extends read-only traversal with blob writes, page allocation, and the
 * serialize-and-log operation that updates a page while recording the change in
 * WAL.
 */
pub trait WritablePolicy: ReadonlyPolicy {
  fn write_blob(
    &self,
    data: Vec<u8>,
  ) -> impl Future<Output = Result<BlobAppendGuard<'_>>> + Send;
  fn commit_write<T: Serializable + Sync>(
    &self,
    slot: WritableSlot<'_>,
    data: &T,
    table: &TableHandleRef,
  ) -> impl Future<Output = Result> + Send;
  fn alloc_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> impl Future<Output = Result<WritableSlot<'_>>> + Send;

  /**
   * Reused pointers may still have existing disk contents, so fetch through the
   * normal read path. Newly allocated file-end pointers have no meaningful old
   * contents and can be allocated in cache without a disk read.
   */
  async fn commit_alloc<T: Serializable + Sync>(
    &self,
    data: &T,
    table: &TableHandleRef,
  ) -> Result<Pointer>
  where
    Self: Sync,
  {
    let free = table.free().alloc();
    let slot = self.alloc_slot(*free, table).await?;
    self.commit_write(slot, data, table).await?;
    Ok(free.take())
  }
}
impl<Policy: WritablePolicy> WritablePolicy for &Policy {
  fn write_blob(
    &self,
    data: Vec<u8>,
  ) -> impl Future<Output = Result<BlobAppendGuard<'_>>> + Send {
    (*self).write_blob(data)
  }
  fn commit_write<T: Serializable + Sync>(
    &self,
    slot: WritableSlot<'_>,
    data: &T,
    table: &TableHandleRef,
  ) -> impl Future<Output = Result> + Send {
    (*self).commit_write(slot, data, table)
  }
  fn alloc_slot(
    &self,
    pointer: Pointer,
    table: &TableHandleRef,
  ) -> impl Future<Output = Result<WritableSlot<'_>>> + Send {
    (*self).alloc_slot(pointer, table)
  }
}

pub enum ResolvedConflict {
  DeadLock,
  Closed,
}

/**
 * Record-creation capabilities required by insert/update paths.
 *
 * Extends writable access with conflict detection, waiting for conflicting
 * owners, and the current transaction/record identity needed to create new
 * version records.
 */
pub trait CreatablePolicy: WritablePolicy {
  fn current_owner(&self) -> TxId;
  fn current_version(&self) -> TxId;
  fn resolve_conflict(
    &self,
    owner: TxId,
  ) -> impl Future<Output = ResolvedConflict> + Send;
}
impl<Policy: CreatablePolicy> CreatablePolicy for &Policy {
  fn resolve_conflict(
    &self,
    owner: TxId,
  ) -> impl Future<Output = ResolvedConflict> + Send {
    (*self).resolve_conflict(owner)
  }
  fn current_owner(&self) -> TxId {
    (*self).current_owner()
  }
  fn current_version(&self) -> TxId {
    (*self).current_version()
  }
}
