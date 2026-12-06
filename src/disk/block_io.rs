use std::io;

use super::{IOHandle, PendingIO, Pointer};
use crate::{
  error::Result,
  page::{Page, PageRef},
  Error,
};

/**
 * Block-addressed wrapper around `IOHandle`.
 *
 * `IOHandle` works with byte offsets and `std::io::Error`. This wrapper maps a
 * logical block pointer to a byte offset (`pointer * N`) and converts IO errors
 * into the engine error type. Writes take a `'static` page view; the caller that
 * owns the buffer keeps it alive in the completion callback.
 */
pub struct BlockIOHandle<const N: usize> {
  handle: IOHandle,
}
impl<const N: usize> BlockIOHandle<N> {
  const SHIFT: u32 = {
    assert!(N.is_power_of_two());
    N.ilog2()
  };
  #[inline(always)]
  const fn cvt(pointer: Pointer) -> u64 {
    pointer << Self::SHIFT
  }

  pub const fn new(handle: IOHandle) -> Self {
    Self { handle }
  }

  pub async fn read(&self, pointer: Pointer, mut page: PageRef<N>) -> Result<PageRef<N>> {
    let static_mut = unsafe { page.as_page_mut().into_static().into_mut_slice() };
    let (result, page) = self
      .handle
      .read_with(static_mut, Self::cvt(pointer), move |result| (result, page))
      .await;
    result.map(|_| page).map_err(Error::IO)
  }

  pub fn write_async_with<
    T: Send + 'static,
    F: FnOnce(io::Result<()>) -> T + Send + 'static,
  >(
    &self,
    pointer: Pointer,
    page: Page<'static, N>,
    callback: F,
  ) -> PendingIO<T> {
    let slice = page.as_slice();
    self.handle.write_with(slice, Self::cvt(pointer), callback)
  }

  #[inline]
  pub fn fsync(&self) -> PendingIO {
    self.handle.fsync()
  }

  pub async fn truncate(&self) -> Result {
    self.handle.truncate().await.map_err(Error::IO)
  }
}
