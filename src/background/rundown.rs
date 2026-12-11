use std::{mem::ManuallyDrop, sync::Arc};

use crate::{
  background::AtomicWaker,
  utils::{ExclusivePin, SharedToken},
};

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
 * Rundown protection: `close` is deferred until every guard handed out by
 * `protect` has been released, and once `close` completes no new guard is
 * granted.
 */
pub struct RundownProtection {
  pin: ExclusivePin,
  closer: AtomicWaker,
}
impl RundownProtection {
  pub fn new() -> Self {
    Self {
      pin: ExclusivePin::new(),
      closer: AtomicWaker::new(),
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
    self.closer.wake();
  }

  pub async fn close(&self) {
    if self.is_closed() {
      return;
    }
    if self.try_close() {
      return;
    }
    self
      .closer
      .poll_with(|| self.try_close().then_some(()))
      .await
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/rundown.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/rundown_loom.rs"]
mod tests;
