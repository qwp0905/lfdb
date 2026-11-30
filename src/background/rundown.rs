use std::{
  mem::ManuallyDrop,
  ptr::null_mut,
  sync::{atomic::Ordering, Arc},
};

use super::{create_task, TaskFulfiller};
use crate::utils::{loom::AtomicPtr, ExclusivePin, SharedToken};

pub struct RundownGuard<'a> {
  token: ManuallyDrop<SharedToken<'a>>,
  protection: &'a RundownProtection,
}
impl<'a> RundownGuard<'a> {
  const fn new(token: SharedToken<'a>, protection: &'a RundownProtection) -> Self {
    Self {
      token: ManuallyDrop::new(token),
      protection,
    }
  }
}
impl<'a> Drop for RundownGuard<'a> {
  fn drop(&mut self) {
    if !unsafe { ManuallyDrop::take(&mut self.token) }.drop_in_place() {
      return;
    }
    self.protection.release();
  }
}

pub struct OwnedRundownGuard {
  token: ManuallyDrop<SharedToken<'static>>,
  protection: Arc<RundownProtection>,
}
impl OwnedRundownGuard {
  const fn new(token: SharedToken<'static>, protection: Arc<RundownProtection>) -> Self {
    Self {
      token: ManuallyDrop::new(token),
      protection,
    }
  }
}
impl Drop for OwnedRundownGuard {
  fn drop(&mut self) {
    if !unsafe { ManuallyDrop::take(&mut self.token) }.drop_in_place() {
      return;
    }
    self.protection.release();
  }
}

/**
 * Rundown protection, as in the Windows kernel: once `close` begins, new guards
 * are refused, and `close` returns only after every guard has been released.
 */
pub struct RundownProtection {
  pin: ExclusivePin,
  closer: AtomicPtr<()>,
}
impl RundownProtection {
  pub fn new() -> Self {
    Self {
      pin: ExclusivePin::new(),
      closer: AtomicPtr::new(null_mut()),
    }
  }

  pub fn protect(&self) -> Option<RundownGuard<'_>> {
    let token = self.pin.try_shared()?;
    Some(RundownGuard::new(token, self))
  }
  pub fn protect_owned(self: &Arc<Self>) -> Option<OwnedRundownGuard> {
    let token = unsafe { self.pin.try_shared()?.into_static() };
    Some(OwnedRundownGuard::new(token, Arc::clone(self)))
  }

  pub fn is_closed(&self) -> bool {
    self.pin.is_exclusive()
  }
  pub fn try_close(&self) -> bool {
    self.pin.try_exclusive().map(ManuallyDrop::new).is_some()
  }

  fn release(&self) {
    let ptr = self.closer.swap(null_mut(), Ordering::AcqRel);
    if ptr.is_null() {
      return;
    }
    let closer = unsafe { TaskFulfiller::<()>::from_raw(ptr) };
    closer.fulfill(());
  }

  pub fn close(&self) {
    if self.is_closed() {
      return;
    }
    loop {
      let (tx, rx) = create_task::<()>();
      // The last release swaps this slot too, so it either takes this fulfiller
      // or this swap acquires its decrement before the retry below.
      let prev = self
        .closer
        .swap(TaskFulfiller::into_raw(tx), Ordering::AcqRel);
      debug_assert!(prev.is_null());
      if self.try_close() {
        return;
      }
      rx.wait().unwrap();
    }
  }
}
impl Drop for RundownProtection {
  fn drop(&mut self) {
    let ptr = self.closer.swap(null_mut(), Ordering::AcqRel);
    if ptr.is_null() {
      return;
    }
    let _ = unsafe { TaskFulfiller::<()>::from_raw(ptr) };
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/rundown.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/rundown_loom.rs"]
mod tests;
