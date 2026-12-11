use std::{
  cell::UnsafeCell,
  mem::{ManuallyDrop, MaybeUninit},
  sync::{atomic::Ordering, RwLock},
};

use crate::{
  disk::{PendingIO, Pointer},
  page::{PageRef, PAGE_SIZE},
  table::TableHandleRef,
  utils::{just_drop, AsyncMutex, AsyncMutexGuard, SBox, ShortenedRwLock},
  wal::{AtomicWriteSeq, WriteSeq},
  Error, Result,
};

/**
 * Exclusive update guard for a cached block.
 *
 * The page and the write seq that made it dirty are installed together under this
 * guard, so both read under the same latch always match.
 */
pub struct BlockLatch<'a> {
  metadata: &'a BlockMetadata,
  dirty: &'a AtomicWriteSeq,
  _guard: AsyncMutexGuard<'a, ()>,
}
impl<'a> BlockLatch<'a> {
  pub fn apply(&mut self, page: PageRef<PAGE_SIZE>, write_seq: WriteSeq) {
    self.metadata.store_page(page);
    self.dirty.store(write_seq, Ordering::Relaxed);
  }
}

const CLEAN: WriteSeq = WriteSeq::MAX;

struct DirtyRollback<'a> {
  block: &'a CachedBlock,
  write_seq: WriteSeq,
}
impl<'a> DirtyRollback<'a> {
  const fn new(block: &'a CachedBlock, write_seq: WriteSeq) -> Self {
    Self { block, write_seq }
  }
}
impl<'a> Drop for DirtyRollback<'a> {
  fn drop(&mut self) {
    self.block.rollback_dirty(self.write_seq);
  }
}

pub struct DirtySnapshot<'a> {
  snapshot: SBox<PageRef<PAGE_SIZE>>,
  rollback: DirtyRollback<'a>,
}
impl<'a> DirtySnapshot<'a> {
  const fn new(
    snapshot: SBox<PageRef<PAGE_SIZE>>,
    block: &'a CachedBlock,
    write_seq: WriteSeq,
  ) -> Self {
    Self {
      snapshot,
      rollback: DirtyRollback::new(block, write_seq),
    }
  }

  pub async fn submit(self) -> Result {
    self
      .rollback
      .block
      .submit_page(self.snapshot)
      .await
      .map_err(Error::IO)?;
    let _ = ManuallyDrop::new(self.rollback);
    Ok(())
  }
}

/**
 * Cached page for one table block.
 *
 * The page pointer can be atomically swapped when a new page version is
 * installed. `dirty` holds the write seq of the newest change not yet on disk.
 * The latch is only needed where the page and `dirty` must be read or written as a
 * pair; touching `dirty` alone is safe without it.
 */
pub struct CachedBlock {
  metadata: UnsafeCell<MaybeUninit<BlockMetadata>>,
  dirty: AtomicWriteSeq,
  latch: AsyncMutex<()>,
}
impl CachedBlock {
  #[inline]
  pub fn uninit() -> Self {
    Self {
      metadata: UnsafeCell::new(MaybeUninit::uninit()),
      dirty: AtomicWriteSeq::new(CLEAN),
      latch: AsyncMutex::new(()),
    }
  }

  #[inline]
  pub async fn latch(&self) -> BlockLatch<'_> {
    let _guard = self.latch.lock().await;
    BlockLatch {
      metadata: unsafe { self.metadata_ref() },
      dirty: &self.dirty,
      _guard,
    }
  }

  pub fn get_dirty(&self) -> Option<WriteSeq> {
    let seq = self.dirty.load(Ordering::Relaxed);
    (seq != CLEAN).then_some(seq)
  }

  pub fn clear_dirty(&self) {
    self.dirty.store(CLEAN, Ordering::Relaxed);
  }

  /**
   * Runs without the latch so it can be called from `Drop`. The only concurrent
   * writer is `apply`, and either order ends with its newer seq, as under the
   * latch. The brief window where the new page is paired with the old seq is
   * invisible, since readers of the pair must wait for the writer's latch.
   */
  fn rollback_dirty(&self, write_seq: WriteSeq) {
    let _ =
      self
        .dirty
        .compare_exchange(CLEAN, write_seq, Ordering::Relaxed, Ordering::Relaxed);
  }

  #[inline]
  pub const fn get_pointer(&self) -> Pointer {
    unsafe { self.metadata_ref().pointer }
  }

  #[inline]
  pub fn load_page(&self) -> SBox<PageRef<PAGE_SIZE>> {
    unsafe { self.metadata_ref().load_page() }
  }

  const unsafe fn metadata_ref(&self) -> &BlockMetadata {
    unsafe { (*self.metadata.get()).assume_init_ref() }
  }

  #[inline]
  pub const fn handle(&self) -> &TableHandleRef {
    unsafe { &self.metadata_ref().handle }
  }

  fn submit_page(&self, page: SBox<PageRef<PAGE_SIZE>>) -> PendingIO {
    let metadata = unsafe { self.metadata_ref() };
    // SAFETY: the callback owns `page` until the write completes, so the view stays
    // valid for as long as the IO worker reads it.
    let static_ref = unsafe { page.as_page().into_static() };
    metadata
      .handle
      .disk()
      .write_async_with(metadata.pointer, static_ref, just_drop(page))
  }

  pub async fn flush_dirty(&self, boundary: WriteSeq) -> Option<DirtySnapshot<'_>> {
    let _latch = self.latch().await;
    let dirty = self.get_dirty()?;
    if dirty >= boundary {
      return None;
    }
    self.clear_dirty();
    let page = self.load_page();
    Some(DirtySnapshot::new(page, self, dirty))
  }

  /**
   * Write the current page to disk.
   */
  pub fn submit_flush(&self) -> PendingIO {
    let page = self.load_page();
    self.submit_page(page)
  }

  pub unsafe fn drop_in_place(&self) {
    unsafe { (*self.metadata.get()).assume_init_drop() };
  }

  pub unsafe fn replace(
    &self,
    page: PageRef<PAGE_SIZE>,
    pointer: Pointer,
    table: TableHandleRef,
  ) {
    let _ = (*self.metadata.get()).assume_init_read();
    self.init(page, pointer, table);
  }

  pub unsafe fn init(
    &self,
    page: PageRef<PAGE_SIZE>,
    pointer: Pointer,
    table: TableHandleRef,
  ) {
    let metadata = BlockMetadata::new(page, pointer, table);
    (*self.metadata.get()).write(metadata);
  }
}

struct BlockMetadata {
  page: RwLock<SBox<PageRef<PAGE_SIZE>>>,
  pointer: Pointer,
  handle: TableHandleRef,
}
impl BlockMetadata {
  fn new(page: PageRef<PAGE_SIZE>, pointer: Pointer, handle: TableHandleRef) -> Self {
    Self {
      page: RwLock::new(SBox::new(page)),
      pointer,
      handle,
    }
  }
  fn load_page(&self) -> SBox<PageRef<PAGE_SIZE>> {
    self.page.rl().clone()
  }
  fn store_page(&self, page: PageRef<PAGE_SIZE>) {
    let page = SBox::new(page);
    *self.page.wl() = page;
  }
}

unsafe impl Send for CachedBlock {}
unsafe impl Sync for CachedBlock {}
