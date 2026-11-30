use std::{
  mem::{forget, ManuallyDrop},
  sync::atomic::Ordering,
};

use super::{
  create_static_ref,
  loom::{AtomicU32, Backoff},
};

/*
 * The high bit is the exclusive marker; the remaining bits store the shared
 * holder count.
 *
 * 0              => unlocked
 * 1..EXCLUSIVE-1 => shared holder count
 * EXCLUSIVE      => exclusive holder
 */
const EXCLUSIVE: u32 = 1 << (u32::BITS - 1);

/**
 * Tiny non-blocking reader/exclusive gate.
 *
 * `ExclusivePin` is a small RW-lock-like primitive used for short lifetime
 * guards. Shared tokens increment the reader count, while an exclusive token
 * can be acquired only when there are no shared holders. It does not park or
 * block; callers decide whether to retry, skip, or close.
 *
 * The high bit is the exclusive marker and the remaining bits store the shared
 * holder count.
 */
#[derive(Debug)]
pub struct ExclusivePin(AtomicU32);
impl ExclusivePin {
  pub fn new() -> Self {
    Self(AtomicU32::new(0))
  }

  /*
   * `try_shared` fails only when an exclusive holder is observed. If the pin is
   * shareable but the counter CAS races with another shared acquire, it retries
   * briefly until the shared count is incremented.
   */
  pub fn try_shared(&self) -> Option<SharedToken<'_>> {
    let backoff = Backoff::new();
    loop {
      let current = self.0.load(Ordering::Acquire);
      if current & EXCLUSIVE != 0 {
        return None;
      }

      if self
        .0
        .compare_exchange_weak(current, current + 1, Ordering::Acquire, Ordering::Relaxed)
        .is_ok()
      {
        return Some(SharedToken(self));
      }
      backoff.spin();
    }
  }

  /*
   * Exclusive acquisition has only one valid transition: 0 -> EXCLUSIVE.
   * Unlike shared acquisition, there is no range of count values to join. If that
   * single transition fails, the caller must decide whether to retry or give up.
   */
  pub fn try_exclusive(&self) -> Option<ExclusiveToken<'_>> {
    self
      .0
      .compare_exchange(0, EXCLUSIVE, Ordering::Acquire, Ordering::Relaxed)
      .ok()
      .map(|_| ExclusiveToken(self))
  }

  #[inline]
  pub fn is_exclusive(&self) -> bool {
    self.0.load(Ordering::Acquire) == EXCLUSIVE
  }

  fn downgrade(&self) {
    debug_assert_eq!(self.0.load(Ordering::Acquire), EXCLUSIVE);
    self.0.store(1, Ordering::Release);
  }

  fn release_exclusive(&self) {
    debug_assert_eq!(self.0.load(Ordering::Acquire), EXCLUSIVE);
    self.0.store(0, Ordering::Release);
  }

  fn drop_shared(&self) {
    self.0.fetch_sub(1, Ordering::Release);
  }
  fn drop_shared_in_place(&self) -> bool {
    self.0.fetch_sub(1, Ordering::AcqRel) == 1
  }
}

pub struct SharedToken<'a>(&'a ExclusivePin);
impl<'a> SharedToken<'a> {
  pub fn drop_in_place(self) -> bool {
    let this = ManuallyDrop::new(self);
    this.0.drop_shared_in_place()
  }
  pub unsafe fn into_static(self) -> SharedToken<'static> {
    let this = ManuallyDrop::new(self);
    SharedToken(create_static_ref(this.0))
  }
}
/*
 * Tokens use lock-style acquire/release ordering.
 *
 * Successful acquisition uses `Acquire`; dropping or downgrading a token uses
 * `Release`. This gives data protected by the pin the usual synchronization
 * boundary expected from a small reader/exclusive gate.
 */
impl<'a> Drop for SharedToken<'a> {
  #[inline]
  fn drop(&mut self) {
    self.0.drop_shared();
  }
}

pub struct ExclusiveToken<'a>(&'a ExclusivePin);
impl<'a> ExclusiveToken<'a> {
  /**
   * Convert the exclusive token back into one shared token.
   *
   * This is the RW-lock-style downgrade operation: after finishing the exclusive
   * mutation, the caller may continue reading under shared protection without
   * fully releasing the pin.
   */
  #[inline]
  pub fn downgrade(self) -> SharedToken<'a> {
    let pin = self.0;
    forget(self);
    pin.downgrade();
    SharedToken(pin)
  }
}
impl<'a> Drop for ExclusiveToken<'a> {
  #[inline]
  fn drop(&mut self) {
    self.0.release_exclusive();
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/pin.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/pin_loom.rs"]
mod tests;
