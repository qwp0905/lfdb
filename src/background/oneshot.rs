use std::{mem::MaybeUninit, sync::atomic::Ordering, task::Waker};

use crate::utils::loom::{AtomicU8, UnsafeCell};

pub enum TryWaitError {
  Disconnected,
  Empty,
}

const STATE_WAITING: u8 = 0;
const STATE_FULFILLED: u8 = 1;
const STATE_DISCONNECTED: u8 = 2;

const PARKED: u8 = 1;
const SHIFT: u8 = 1;

pub struct Oneshot<T> {
  state: AtomicU8,
  value: UnsafeCell<MaybeUninit<T>>,
  waker: UnsafeCell<Option<Waker>>,
}
impl<T> Oneshot<T> {
  pub fn new() -> Self {
    Self {
      state: AtomicU8::new(STATE_WAITING << SHIFT),
      value: UnsafeCell::new(MaybeUninit::uninit()),
      waker: UnsafeCell::new(None),
    }
  }

  pub unsafe fn fulfill_and_wake(&self, result: T) {
    self.value.with_mut(|v| unsafe { (*v).write(result) });
    let mut state = self.state.load(Ordering::Acquire);
    loop {
      match state >> SHIFT {
        STATE_WAITING => {}
        STATE_FULFILLED => unreachable!(),
        STATE_DISCONNECTED => return unsafe { self.drop_value() },
        _ => unreachable!(),
      }

      if let Err(err) = self.state.compare_exchange_weak(
        state,
        STATE_FULFILLED << SHIFT,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        state = err;
        continue;
      }
      if state & PARKED == 0 {
        return;
      }

      self
        .waker
        .with(|v| unsafe { (*v).as_ref().map(Waker::wake_by_ref) });
      return;
    }
  }

  pub unsafe fn register(&self, waker: &Waker) -> std::result::Result<T, TryWaitError> {
    let mut state = self.state.load(Ordering::Acquire);
    loop {
      match state >> SHIFT {
        STATE_WAITING => {}
        STATE_FULFILLED => {
          let Err(err) = self.state.compare_exchange_weak(
            state,
            STATE_DISCONNECTED << SHIFT,
            Ordering::Release,
            Ordering::Acquire,
          ) else {
            return Ok(unsafe { self.read_value() });
          };

          state = err;
          continue;
        }
        STATE_DISCONNECTED => return Err(TryWaitError::Disconnected),
        _ => unreachable!(),
      };

      let erased = state & !PARKED;
      if state != erased {
        if self.waker.with(|v| unsafe {
          (*v)
            .as_ref()
            .is_some_and(|prev| Waker::will_wake(prev, waker))
        }) {
          return Err(TryWaitError::Empty);
        };

        if let Err(err) = self.state.compare_exchange_weak(
          state,
          erased,
          Ordering::Release,
          Ordering::Acquire,
        ) {
          state = err;
          continue;
        }
      }

      self.waker.with_mut(|v| unsafe { *v = Some(waker.clone()) });
      let Err(err) = self.state.compare_exchange_weak(
        erased,
        erased | PARKED,
        Ordering::Release,
        Ordering::Acquire,
      ) else {
        return Err(TryWaitError::Empty);
      };

      state = err;
    }
  }

  unsafe fn read_value(&self) -> T {
    self.value.with(|v| unsafe { (*v).assume_init_read() })
  }
  unsafe fn drop_value(&self) {
    self.value.with_mut(|v| unsafe { (*v).assume_init_drop() });
  }

  pub unsafe fn drop_receiver(&self) {
    let state = self
      .state
      .swap(STATE_DISCONNECTED << SHIFT, Ordering::AcqRel);
    if state >> SHIFT == STATE_FULFILLED {
      unsafe { self.drop_value() };
    }
  }

  pub unsafe fn drop_sender(&self) {
    let mut state = self.state.load(Ordering::Acquire);
    loop {
      match state >> SHIFT {
        STATE_FULFILLED | STATE_DISCONNECTED => return,
        STATE_WAITING => {}
        _ => unreachable!(),
      }

      if let Err(err) = self.state.compare_exchange_weak(
        state,
        STATE_DISCONNECTED << SHIFT,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        state = err;
        continue;
      }
      if state & PARKED != 0 {
        self
          .waker
          .with(|v| unsafe { (*v).as_ref().map(Waker::wake_by_ref) });
      }
      return;
    }
  }
}

unsafe impl<T: Send> Sync for Oneshot<T> {}
unsafe impl<T: Send> Send for Oneshot<T> {}
