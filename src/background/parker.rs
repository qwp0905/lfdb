use std::{future::poll_fn, mem::ManuallyDrop, ops::Deref, sync::atomic::Ordering, task};

use crate::utils::{
  loom::{fence, AtomicBool, AtomicU8},
  MsQueue, PushGuard,
};

pub struct OnceParker {
  opened: AtomicBool,
  parker: ThreadParker,
}
impl OnceParker {
  pub fn new() -> Self {
    Self {
      opened: AtomicBool::new(false),
      parker: ThreadParker::new(),
    }
  }

  pub async fn park(&self) {
    loop {
      if self.is_woken() {
        return;
      }

      if self
        .parker
        .poll_with(|| self.is_woken().then_some(()))
        .await
        .is_some()
      {
        return;
      };
    }
  }

  pub fn wake_all(&self) {
    if self.opened.fetch_or(true, Ordering::AcqRel) {
      return;
    }
    self.parker.wake_all();
  }

  pub fn is_woken(&self) -> bool {
    self.opened.load(Ordering::Acquire)
  }
}
impl Default for OnceParker {
  fn default() -> Self {
    Self::new()
  }
}

const STATE_QUEUED: u8 = 0;
const STATE_PARKED: u8 = 1;
const STATE_CANCELED: u8 = 2;

pub(crate) struct Waker {
  state: AtomicU8,
  inner: task::Waker,
}
impl Waker {
  fn new(inner: task::Waker) -> Self {
    Self {
      state: AtomicU8::new(STATE_QUEUED),
      inner,
    }
  }

  fn try_park(&self) -> bool {
    self
      .state
      .compare_exchange(
        STATE_QUEUED,
        STATE_PARKED,
        Ordering::Relaxed,
        Ordering::Relaxed,
      )
      .is_ok()
  }
  fn clear_park(&self) -> bool {
    self
      .state
      .compare_exchange(
        STATE_PARKED,
        STATE_CANCELED,
        Ordering::Relaxed,
        Ordering::Relaxed,
      )
      .is_ok()
  }
  fn try_wake(&self) -> bool {
    match self.state.swap(STATE_CANCELED, Ordering::Relaxed) {
      STATE_QUEUED => return true,
      STATE_PARKED => {}
      STATE_CANCELED => return false,
      _ => unreachable!(),
    };
    self.inner.wake_by_ref();
    true
  }

  fn try_cancel(&self) -> bool {
    self
      .state
      .compare_exchange(
        STATE_QUEUED,
        STATE_CANCELED,
        Ordering::Relaxed,
        Ordering::Relaxed,
      )
      .is_ok()
  }
}

/**
 * The parker relies on the queue only for happens-before from push to the pop
 * that returns the value, so it stays correct regardless of the implementation.
 */
pub(crate) trait WakerQueue<T>: Default {
  type PushRef<'a>: Deref<Target = T>
  where
    Self: 'a;
  fn push(&self, value: T) -> Self::PushRef<'_>;
  fn pop_until(&self, predicate: impl FnMut(&T) -> bool) -> bool;
}
impl<T> WakerQueue<T> for MsQueue<T> {
  type PushRef<'a>
    = PushGuard<T>
  where
    Self: 'a;

  fn push(&self, value: T) -> Self::PushRef<'_> {
    unsafe { self.push_ref(value) }
  }

  fn pop_until(&self, predicate: impl FnMut(&T) -> bool) -> bool {
    MsQueue::pop_until(self, predicate)
  }
}

pub struct ThreadParker<Q: WakerQueue<Waker> = MsQueue<Waker>> {
  queue: Q,
}
impl<Q: WakerQueue<Waker>> ThreadParker<Q> {
  pub fn new() -> Self {
    Self {
      queue: Q::default(),
    }
  }

  pub fn wake_once(&self) -> bool {
    fence(Ordering::SeqCst);
    self.queue.pop_until(Waker::try_wake)
  }

  pub fn wake_all(&self) {
    fence(Ordering::SeqCst);
    self.queue.pop_until(|waker| {
      waker.try_wake();
      false
    });
  }

  pub async fn poll_with<T, F: FnOnce() -> Option<T>>(&self, has_next: F) -> Option<T> {
    let mut has_next = Some(has_next);
    let mut guard: Option<ClearPark<'_, Q>> = None;
    poll_fn(move |cx| {
      let Some(has_next) = has_next.take() else {
        if let Some(guard) = guard.take() {
          guard.disarm();
        }
        return task::Poll::Ready(None);
      };

      match self.register(has_next, cx.waker().clone()) {
        RegisterState::Registered(g) => guard = Some(g),
        RegisterState::Canceled(v) => return task::Poll::Ready(Some(v)),
        RegisterState::Woken => return task::Poll::Ready(None),
      };
      task::Poll::Pending
    })
    .await
  }

  pub fn register<T>(
    &self,
    has_next: impl FnOnce() -> Option<T>,
    waker: task::Waker,
  ) -> RegisterState<'_, Q, T> {
    let guard = self.queue.push(Waker::new(waker));
    // Pairs with the fence in wake, so either the waker finds this entry or
    // has_next sees the work published before the wake.
    fence(Ordering::SeqCst);
    let Some(next) = has_next() else {
      if !guard.try_park() {
        return RegisterState::Woken;
      };
      return RegisterState::Registered(ClearPark::new(guard, self));
    };
    if !guard.try_cancel() {
      self.wake_once();
    }
    RegisterState::Canceled(next)
  }
}
impl<Q: WakerQueue<Waker>> Drop for ThreadParker<Q> {
  fn drop(&mut self) {
    self.wake_all();
  }
}

pub enum RegisterState<'a, Q: WakerQueue<Waker> + 'a, T> {
  Registered(ClearPark<'a, Q>),
  Canceled(T),
  Woken,
}

pub struct ClearPark<'a, Q: WakerQueue<Waker> + 'a> {
  guard: ManuallyDrop<Q::PushRef<'a>>,
  parker: &'a ThreadParker<Q>,
}
impl<'a, Q: WakerQueue<Waker> + 'a> ClearPark<'a, Q> {
  const fn new(guard: Q::PushRef<'a>, parker: &'a ThreadParker<Q>) -> Self {
    Self {
      guard: ManuallyDrop::new(guard),
      parker,
    }
  }
  pub fn disarm(self) {
    let mut this = ManuallyDrop::new(self);
    this.guard.clear_park();
    unsafe { ManuallyDrop::drop(&mut this.guard) };
  }
}
impl<'a, Q: WakerQueue<Waker> + 'a> Drop for ClearPark<'a, Q> {
  fn drop(&mut self) {
    if !self.guard.clear_park() {
      self.parker.wake_once();
    }
    unsafe { ManuallyDrop::drop(&mut self.guard) };
  }
}

#[cfg(all(test, loom))]
#[path = "tests/parker_loom.rs"]
mod tests;
