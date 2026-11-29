use std::{ptr::null_mut, sync::atomic::Ordering};

use super::loom::AtomicPtr;

/**
 * A cell set at most once, where neither readers nor racing writers block.
 * The first value set wins and stays until the cell drops.
 */
pub struct OnceBox<T>(AtomicPtr<T>);
impl<T> OnceBox<T> {
  pub fn new() -> Self {
    Self(AtomicPtr::new(null_mut()))
  }

  pub fn get(&self) -> Option<&T> {
    let ptr = self.0.load(Ordering::Acquire);
    unsafe { ptr.as_ref() }
  }

  pub fn set(&self, value: T) -> Result<(), &T> {
    if let Some(prev) = self.get() {
      return Err(prev);
    }
    self.publish(value).map(|_| ())
  }

  /**
   * Racing callers may each run `init`, since none of them waits for another.
   * Only the first published result is kept, and the rest are dropped.
   */
  pub fn get_or_init(&self, init: impl FnOnce() -> T) -> &T {
    if let Some(value) = self.get() {
      return value;
    }
    let (Ok(value) | Err(value)) = self.publish(init());
    value
  }

  fn publish(&self, value: T) -> Result<&T, &T> {
    let new = Box::into_raw(Box::new(value));
    let Err(prev) =
      self
        .0
        .compare_exchange(null_mut(), new, Ordering::Release, Ordering::Acquire)
    else {
      return Ok(unsafe { &*new });
    };
    drop(unsafe { Box::from_raw(new) });
    Err(unsafe { &*prev })
  }
}
impl<T> Drop for OnceBox<T> {
  fn drop(&mut self) {
    // `&mut self` already orders every earlier access before this load.
    let ptr = self.0.load(Ordering::Relaxed);
    if ptr.is_null() {
      return;
    }
    drop(unsafe { Box::from_raw(ptr) });
  }
}

unsafe impl<T: Send> Send for OnceBox<T> {}
unsafe impl<T: Send + Sync> Sync for OnceBox<T> {}

#[cfg(all(test, not(loom)))]
#[path = "tests/once.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/once_loom.rs"]
mod tests;
