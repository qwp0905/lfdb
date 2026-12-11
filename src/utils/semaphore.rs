use std::sync::atomic::Ordering;

use crate::background::ThreadParker;

use super::loom::AtomicU32;

const WAITING: u32 = 1;
const PERMIT: u32 = 2;

/**
 * The waiter bit shares one word with the permits, so a release and a waiter
 * raising the bit are ordered by the same atomic and the later one always sees the
 * other. A woken waiter keeps the bit when it takes a permit, because the release
 * that woke it cleared the bit while others may still be parked.
 */
pub struct Semaphore {
  state: AtomicU32,
  parker: ThreadParker,
}
impl Semaphore {
  pub fn new(permits: u32) -> Self {
    Self {
      state: AtomicU32::new(permits * PERMIT),
      parker: ThreadParker::new(),
    }
  }

  fn try_acquire(&self, waiting: u32) -> Option<Permit<'_>> {
    let mut state = self.state.load(Ordering::Relaxed);
    while state >= PERMIT {
      match self.state.compare_exchange_weak(
        state,
        (state - PERMIT) | waiting,
        Ordering::Acquire,
        Ordering::Relaxed,
      ) {
        Ok(_) => return Some(Permit(self)),
        Err(err) => state = err,
      };
    }
    None
  }

  fn try_acquire_contended(&self) -> Option<Permit<'_>> {
    self.state.fetch_or(WAITING, Ordering::Relaxed);
    self.try_acquire(WAITING)
  }

  pub async fn acquire(&self) -> Permit<'_> {
    if let Some(permit) = self.try_acquire(0) {
      return permit;
    }
    loop {
      if let Some(permit) = self.parker.poll_with(|| self.try_acquire_contended()).await {
        return permit;
      }
    }
  }

  fn release(&self) {
    let mut state = self.state.load(Ordering::Relaxed);
    while let Err(current) = self.state.compare_exchange_weak(
      state,
      (state + PERMIT) & !WAITING,
      Ordering::Release,
      Ordering::Relaxed,
    ) {
      state = current;
    }
    if state & WAITING == 0 {
      return;
    }
    self.parker.wake_once();
  }
}

pub struct Permit<'a>(&'a Semaphore);
impl<'a> Drop for Permit<'a> {
  fn drop(&mut self) {
    self.0.release();
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/semaphore.rs"]
mod tests;
