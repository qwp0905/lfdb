use std::{
  ops::{Deref, DerefMut},
  sync::{
    atomic::Ordering, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
  },
};

use crate::background::ThreadParker;

use super::loom::{AtomicU8, UnsafeCell};

/**
 * Extension trait for `Mutex::lock().unwrap()`.
 */
pub trait ShortenedMutex<T: ?Sized> {
  fn l(&self) -> MutexGuard<'_, T>;
}
impl<T: ?Sized> ShortenedMutex<T> for Mutex<T> {
  #[inline(always)]
  fn l(&self) -> MutexGuard<'_, T> {
    self.lock().unwrap()
  }
}

/**
 * Extension trait for `RwLock::{read, write}().unwrap()`.
 */
pub trait ShortenedRwLock<T: ?Sized> {
  fn rl(&self) -> RwLockReadGuard<'_, T>;
  fn wl(&self) -> RwLockWriteGuard<'_, T>;
}
impl<T: ?Sized> ShortenedRwLock<T> for RwLock<T> {
  #[inline(always)]
  fn rl(&self) -> RwLockReadGuard<'_, T> {
    self.read().unwrap()
  }
  #[inline(always)]
  fn wl(&self) -> RwLockWriteGuard<'_, T> {
    self.write().unwrap()
  }
}

pub struct AsyncMutex<T> {
  state: AtomicU8,
  parker: ThreadParker,
  value: UnsafeCell<T>,
}
impl<T> AsyncMutex<T> {
  const UNLOCKED: u8 = 0;
  const LOCKED: u8 = 1;
  const CONTENDED: u8 = 2;
  pub fn new(value: T) -> Self {
    Self {
      state: AtomicU8::new(Self::UNLOCKED),
      parker: ThreadParker::new(),
      value: UnsafeCell::new(value),
    }
  }

  fn is_contended(&self) -> Option<u8> {
    let state = self.state.load(Ordering::Relaxed);
    (state != Self::CONTENDED).then_some(state)
  }

  fn unlock(&self) {
    if self.state.swap(Self::UNLOCKED, Ordering::Release) != Self::CONTENDED {
      return;
    }
    self.parker.wake_once();
  }

  pub async fn lock(&self) -> AsyncMutexGuard<'_, T> {
    let Err(mut state) = self.state.compare_exchange(
      Self::UNLOCKED,
      Self::LOCKED,
      Ordering::Acquire,
      Ordering::Relaxed,
    ) else {
      return AsyncMutexGuard(self);
    };

    loop {
      if state != Self::CONTENDED
        && self.state.swap(Self::CONTENDED, Ordering::Acquire) == Self::UNLOCKED
      {
        return AsyncMutexGuard(self);
      }
      if let Some(s) = self.parker.poll_with(|| self.is_contended()).await {
        state = s;
        continue;
      };
      state = self.state.load(Ordering::Relaxed)
    }
  }
}
pub struct AsyncMutexGuard<'a, T>(&'a AsyncMutex<T>);
impl<'a, T> Drop for AsyncMutexGuard<'a, T> {
  fn drop(&mut self) {
    self.0.unlock();
  }
}
impl<'a, T> Deref for AsyncMutexGuard<'a, T> {
  type Target = T;
  fn deref(&self) -> &Self::Target {
    self.0.value.with(|v| unsafe { &*v })
  }
}
impl<'a, T> DerefMut for AsyncMutexGuard<'a, T> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    self.0.value.with_mut(|v| unsafe { &mut *v })
  }
}
unsafe impl<T: Send> Send for AsyncMutex<T> {}
unsafe impl<T: Send> Sync for AsyncMutex<T> {}
