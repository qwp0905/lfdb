use std::{
  cell::OnceCell,
  future::{poll_fn, Future},
  pin::pin,
  sync::{atomic::Ordering, Arc},
  task::{Context, Poll, Wake, Waker},
  thread::park_timeout,
  time::Duration,
};

use crate::utils::loom::{
  thread::{current, park, Thread},
  thread_local, AtomicU8, UnsafeCell,
};

#[cfg(not(loom))]
thread_local! {
  static WAKER: OnceCell<Waker> = const { OnceCell::new() };
}
#[cfg(loom)]
thread_local! {
  static WAKER: OnceCell<Waker> = OnceCell::new();
}

pub struct ThreadWaker(Thread);
impl ThreadWaker {
  pub fn init() -> Waker {
    WAKER.with(|v| {
      v.get_or_init(|| Waker::from(Arc::new(ThreadWaker(current()))))
        .clone()
    })
  }
  pub fn park() {
    park();
  }
  pub fn park_timeout(dur: Duration) {
    park_timeout(dur);
  }
}
impl Wake for ThreadWaker {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
  fn wake_by_ref(self: &Arc<Self>) {
    self.0.unpark();
  }
}

pub fn block_on<T, F>(future: F) -> T
where
  F: Future<Output = T>,
{
  let waker = ThreadWaker::init();
  block_on_with(future, &waker)
}

pub fn block_on_with<T, F>(future: F, waker: &Waker) -> T
where
  F: Future<Output = T>,
{
  let mut future = pin!(future);
  let mut context = Context::from_waker(waker);
  let backoff = crossbeam_utils::Backoff::new();
  loop {
    match future.as_mut().poll(&mut context) {
      Poll::Ready(v) => return v,
      Poll::Pending => {}
    }
    if !backoff.is_completed() {
      backoff.snooze();
      continue;
    }
    backoff.reset();
    ThreadWaker::park();
  }
}

/**
 * A single waker slot for one registrant and any number of wakers.
 */
pub struct AtomicWaker {
  state: AtomicU8,
  waker: UnsafeCell<Option<Waker>>,
}
impl AtomicWaker {
  const WAITING: u8 = 0;
  const REGISTERING: u8 = 0b01;
  const WAKING: u8 = 0b10;

  pub fn new() -> Self {
    Self {
      state: AtomicU8::new(Self::WAITING),
      waker: UnsafeCell::new(None),
    }
  }

  pub async fn poll_with<T, F: Fn() -> Option<T>>(&self, poll: F) -> T {
    poll_fn(|cx| {
      self.register(cx.waker());
      if let Some(next) = poll() {
        return Poll::Ready(next);
      };
      Poll::Pending
    })
    .await
  }

  /**
   * A wake is not remembered before registration, but registering acquires what
   * every earlier wake published, so the caller checks its condition right after.
   */
  pub fn register(&self, waker: &Waker) {
    let state = self
      .state
      .compare_exchange(
        Self::WAITING,
        Self::REGISTERING,
        Ordering::Acquire,
        Ordering::Acquire,
      )
      .unwrap_or_else(|state| state);
    // The wake in progress took the previous waker, so this one is woken here.
    if state == Self::WAKING {
      return waker.wake_by_ref();
    }
    if state != Self::WAITING {
      return;
    }

    self.waker.with_mut(|slot| {
      let slot = unsafe { &mut *slot };
      if slot.as_ref().is_some_and(|old| old.will_wake(waker)) {
        return;
      }
      *slot = Some(waker.clone());
    });

    let Err(state) = self.state.compare_exchange(
      Self::REGISTERING,
      Self::WAITING,
      Ordering::AcqRel,
      Ordering::Acquire,
    ) else {
      return;
    };
    debug_assert_eq!(state, Self::REGISTERING | Self::WAKING);

    // Wakes that met the locked slot left their wake to this registrant, and the
    // swap acquires them for the caller's recheck.
    let woken = self.waker.with_mut(|slot| unsafe { (*slot).take() });
    self.state.swap(Self::WAITING, Ordering::AcqRel);
    if let Some(waker) = woken {
      waker.wake();
    }
  }

  pub fn wake(&self) {
    let Some(waker) = self.take() else {
      return;
    };
    waker.wake();
  }

  fn take(&self) -> Option<Waker> {
    // Pairs with the registrant taking the slot, so its recheck sees what the
    // caller published before waking.
    if self.state.fetch_or(Self::WAKING, Ordering::AcqRel) != Self::WAITING {
      // The holder of the slot sees the WAKING bit and takes care of the wake.
      return None;
    }
    let waker = self.waker.with_mut(|slot| unsafe { (*slot).take() });
    self.state.swap(Self::WAITING, Ordering::Release);
    waker
  }
}
impl Default for AtomicWaker {
  fn default() -> Self {
    Self::new()
  }
}
/**
 * SAFETY: the slot is only touched by the side holding `REGISTERING` or
 * `WAKING`, which the state word hands out to one side at a time.
 */
unsafe impl Sync for AtomicWaker {}

#[cfg(all(test, loom))]
#[path = "tests/waker_loom.rs"]
mod tests;
