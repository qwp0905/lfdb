use std::{
  mem::ManuallyDrop,
  sync::{atomic::Ordering, Arc},
};

use super::loom::{spin_loop, AtomicU32};
use super::MsQueue;
use crate::background::{ThreadParker, Waker, WakerQueue};

const READ_LOCKED: u32 = 1;
const MASK: u32 = (1 << 30) - 1;
const WRITE_LOCKED: u32 = MASK;
const DOWNGRADE: u32 = READ_LOCKED.wrapping_sub(WRITE_LOCKED);
const MAX_READERS: u32 = MASK - 1;
/**
 * A waiter sets its waiting bit in the same RMW that finds the lock
 * unavailable, so any release after that RMW reads the mark and wakes it.
 */
const READERS_WAITING: u32 = 1 << 30;
const WRITERS_WAITING: u32 = 1 << 31;

#[cfg(not(loom))]
const SPIN: usize = 100;
/**
 * Every load in a spin is a loom branch point, so loom spins once.
 */
#[cfg(loom)]
const SPIN: usize = 1;

#[inline]
const fn is_unlocked(state: u32) -> bool {
  state & MASK == 0
}
#[inline]
const fn is_write_locked(state: u32) -> bool {
  state & MASK == WRITE_LOCKED
}
#[inline]
const fn has_readers_waiting(state: u32) -> bool {
  state & READERS_WAITING != 0
}
#[inline]
const fn has_writers_waiting(state: u32) -> bool {
  state & WRITERS_WAITING != 0
}
#[inline]
const fn is_read_lockable(state: u32) -> bool {
  state & MASK < MAX_READERS && !has_readers_waiting(state) && !has_writers_waiting(state)
}
/**
 * A downgrade wakes readers while writers keep waiting, so a reader that has
 * slept may join readers already holding the lock past the writer preference.
 */
#[inline]
const fn is_read_lockable_after_wakeup(state: u32) -> bool {
  state & MASK < MAX_READERS
    && !has_readers_waiting(state)
    && !is_write_locked(state)
    && !is_unlocked(state)
}
#[inline]
const fn is_read_lockable_for(state: u32, has_slept: bool) -> bool {
  (has_slept && is_read_lockable_after_wakeup(state)) || is_read_lockable(state)
}

/**
 * Port of std's futex `RwLock` (`library/std/src/sys/sync/rwlock/futex.rs`),
 * which documents the state layout and wake rules.
 *
 * Waiters queue in user space instead of on a futex, so the same lock can hand
 * its waits to an async runtime later, which std's kernel-side waiting cannot.
 */
pub struct RwMutex<Q: WakerQueue<Waker> = MsQueue<Waker>> {
  state: AtomicU32,
  readers: ThreadParker<Q>,
  writers: ThreadParker<Q>,
}
impl<Q: WakerQueue<Waker>> RwMutex<Q> {
  pub fn new() -> Self {
    Self {
      state: AtomicU32::new(0),
      readers: ThreadParker::new(),
      writers: ThreadParker::new(),
    }
  }

  pub fn try_read(&self) -> Option<ReadGuard<'_, Q>> {
    self
      .try_read_lock(self.load(), false)
      .then(|| ReadGuard(self))
  }

  pub fn try_read_owned(self: &Arc<Self>) -> Option<OwnedReadGuard<Q>> {
    self
      .try_read_lock(self.load(), false)
      .then(|| OwnedReadGuard(self.clone()))
  }

  pub fn try_write(&self) -> Option<WriteGuard<'_, Q>> {
    self
      .try_write_lock(self.load(), 0)
      .then(|| WriteGuard(self))
  }

  pub fn read(&self) -> ReadGuard<'_, Q> {
    if self.try_read_lock(self.load(), false) {
      return ReadGuard(self);
    }
    let mut has_slept = false;
    loop {
      if self.try_read_lock(self.spin_read(), has_slept) {
        return ReadGuard(self);
      }
      if self
        .readers
        .park_or_cancel(|| self.try_read_or_mark(has_slept).then_some(()))
        .is_some()
      {
        return ReadGuard(self);
      }
      has_slept = true;
    }
  }

  pub fn write(&self) -> WriteGuard<'_, Q> {
    if self.try_write_lock(self.load(), 0) {
      return WriteGuard(self);
    }
    let mut waiting = 0;
    loop {
      if self.try_write_lock(self.spin_write(), waiting) {
        return WriteGuard(self);
      }
      if self
        .writers
        .park_or_cancel(|| self.try_write_or_mark(waiting).then_some(()))
        .is_some()
      {
        return WriteGuard(self);
      }
      // A wake clears the bit for every writer, so one that has slept keeps it
      // set for those still queued.
      waiting = WRITERS_WAITING;
    }
  }

  #[inline]
  pub fn is_write_locked(&self) -> bool {
    is_write_locked(self.state.load(Ordering::Acquire))
  }

  #[inline]
  fn load(&self) -> u32 {
    self.state.load(Ordering::Relaxed)
  }

  fn spin_until(&self, done: impl Fn(u32) -> bool) -> u32 {
    let mut spin = SPIN;
    loop {
      let state = self.load();
      if done(state) || spin == 0 {
        return state;
      }
      spin_loop();
      spin -= 1;
    }
  }

  fn spin_read(&self) -> u32 {
    self.spin_until(|state| {
      !is_write_locked(state) || has_readers_waiting(state) || has_writers_waiting(state)
    })
  }

  fn spin_write(&self) -> u32 {
    self.spin_until(|state| is_unlocked(state) || has_writers_waiting(state))
  }

  fn try_read_lock(&self, state: u32, has_slept: bool) -> bool {
    self.try_acquire(state, |state| {
      is_read_lockable_for(state, has_slept).then(|| state + READ_LOCKED)
    })
  }

  fn try_write_lock(&self, state: u32, waiters: u32) -> bool {
    self.try_acquire(state, |state| {
      is_unlocked(state).then_some(state | WRITE_LOCKED | waiters)
    })
  }

  fn try_acquire(&self, mut current: u32, next: impl Fn(u32) -> Option<u32>) -> bool {
    loop {
      let Some(new) = next(current) else {
        return false;
      };
      let Err(actual) = self.state.compare_exchange_weak(
        current,
        new,
        Ordering::Acquire,
        Ordering::Relaxed,
      ) else {
        return true;
      };
      current = actual;
    }
  }

  fn try_read_or_mark(&self, has_slept: bool) -> bool {
    let mut current = self.state.load(Ordering::Relaxed);
    loop {
      let (new, acquired) = match is_read_lockable_for(current, has_slept) {
        true => (current + READ_LOCKED, true),
        false => {
          assert_ne!(current & MASK, MAX_READERS, "too many active read locks");
          (current | READERS_WAITING, false)
        }
      };
      let Err(actual) = self.state.compare_exchange_weak(
        current,
        new,
        Ordering::AcqRel,
        Ordering::Relaxed,
      ) else {
        return acquired;
      };
      current = actual;
    }
  }

  fn try_write_or_mark(&self, waiters: u32) -> bool {
    let mut current = self.state.load(Ordering::Relaxed);
    loop {
      let (new, acquired) = match is_unlocked(current) {
        true => (current | WRITE_LOCKED | waiters, true),
        false => (current | WRITERS_WAITING, false),
      };
      let Err(actual) = self.state.compare_exchange_weak(
        current,
        new,
        Ordering::AcqRel,
        Ordering::Relaxed,
      ) else {
        return acquired;
      };
      current = actual;
    }
  }

  fn release_read(&self) -> bool {
    let state = self.state.fetch_sub(READ_LOCKED, Ordering::Release) - READ_LOCKED;
    debug_assert!(!has_readers_waiting(state) || has_writers_waiting(state));
    let last = is_unlocked(state);
    if last && has_writers_waiting(state) {
      self.wake_writer_or_readers(state);
    }
    last
  }

  fn release_write(&self) {
    let state = self.state.fetch_sub(WRITE_LOCKED, Ordering::Release) - WRITE_LOCKED;
    debug_assert!(is_unlocked(state));
    if has_writers_waiting(state) || has_readers_waiting(state) {
      self.wake_writer_or_readers(state);
    }
  }

  fn downgrade(&self) {
    let state = self.state.fetch_add(DOWNGRADE, Ordering::Release);
    debug_assert!(is_write_locked(state));
    if has_readers_waiting(state) {
      self.state.fetch_sub(READERS_WAITING, Ordering::Acquire);
      self.readers.wake_all();
    }
  }

  /**
   * Whoever clears a waiting bit owns the wake, and a cleared bit must have
   * been read by an RMW that acquires the marks of the waiters it covers.
   */
  fn wake_writer_or_readers(&self, mut state: u32) {
    debug_assert!(is_unlocked(state));
    if state == WRITERS_WAITING {
      match self
        .state
        .compare_exchange(state, 0, Ordering::Acquire, Ordering::Relaxed)
      {
        Ok(_) => {
          self.writers.wake_once();
          return;
        }
        Err(actual) => state = actual,
      }
    }

    if state == READERS_WAITING + WRITERS_WAITING {
      if self
        .state
        .compare_exchange(state, READERS_WAITING, Ordering::Acquire, Ordering::Relaxed)
        .is_err()
      {
        return;
      }
      if self.writers.wake_once() {
        return;
      }
      state = READERS_WAITING;
    }

    if state == READERS_WAITING
      && self
        .state
        .compare_exchange(state, 0, Ordering::Acquire, Ordering::Relaxed)
        .is_ok()
    {
      self.readers.wake_all();
    }
  }
}

pub struct ReadGuard<'a, Q: WakerQueue<Waker> = MsQueue<Waker>>(&'a RwMutex<Q>);
impl<'a, Q: WakerQueue<Waker>> ReadGuard<'a, Q> {
  /**
   * For callers that track slot occupancy themselves and act on the last release.
   */
  pub fn drop_in_place(self) -> bool {
    let this = ManuallyDrop::new(self);
    this.0.release_read()
  }
}
impl<'a, Q: WakerQueue<Waker>> Drop for ReadGuard<'a, Q> {
  #[inline]
  fn drop(&mut self) {
    self.0.release_read();
  }
}

pub struct OwnedReadGuard<Q: WakerQueue<Waker> = MsQueue<Waker>>(Arc<RwMutex<Q>>);
impl<Q: WakerQueue<Waker>> Drop for OwnedReadGuard<Q> {
  #[inline]
  fn drop(&mut self) {
    self.0.release_read();
  }
}

pub struct WriteGuard<'a, Q: WakerQueue<Waker> = MsQueue<Waker>>(&'a RwMutex<Q>);
impl<'a, Q: WakerQueue<Waker>> WriteGuard<'a, Q> {
  pub fn downgrade(self) -> ReadGuard<'a, Q> {
    let this = ManuallyDrop::new(self);
    this.0.downgrade();
    ReadGuard(this.0)
  }
}
impl<'a, Q: WakerQueue<Waker>> Drop for WriteGuard<'a, Q> {
  #[inline]
  fn drop(&mut self) {
    self.0.release_write();
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/rw_mutex.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/rw_mutex_loom.rs"]
mod tests;
