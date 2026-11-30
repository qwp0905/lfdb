use std::array::from_fn;

use loom::{
  cell::UnsafeCell,
  sync::atomic::{AtomicBool, AtomicUsize},
  thread,
};

use super::*;

const SLOTS: usize = 16;

/**
 * Weakest queue the parker may rely on: a pop that returns a value synchronizes
 * with its push and nothing else, a value whose push is still in flight may be
 * missed, and an empty pop synchronizes with nobody. Values stay alive until
 * the queue drops, since reclamation is the real queue's own responsibility.
 */
struct WeakQueue<T> {
  len: AtomicUsize,
  published: [AtomicBool; SLOTS],
  slots: [UnsafeCell<Option<T>>; SLOTS],
}
impl<T> WeakQueue<T> {
  fn get(&self, index: usize) -> &T {
    self.slots[index].with(|slot| unsafe { (*slot).as_ref().unwrap() })
  }
}
impl<T> Default for WeakQueue<T> {
  fn default() -> Self {
    Self {
      len: AtomicUsize::new(0),
      published: from_fn(|_| AtomicBool::new(false)),
      slots: from_fn(|_| UnsafeCell::new(None)),
    }
  }
}
impl<T> WakerQueue<T> for WeakQueue<T> {
  type PushRef<'a>
    = &'a T
  where
    Self: 'a;

  fn push(&self, value: T) -> Self::PushRef<'_> {
    let index = self.len.fetch_add(1, Ordering::Relaxed);
    assert!(index < SLOTS, "scenario pushed more than {SLOTS} entries");
    self.slots[index].with_mut(|slot| unsafe { *slot = Some(value) });
    self.published[index].store(true, Ordering::Release);
    self.get(index)
  }

  fn pop_until(&self, mut predicate: impl FnMut(&T) -> bool) -> bool {
    let len = self.len.load(Ordering::Relaxed).min(SLOTS);
    for index in 0..len {
      let published = &self.published[index];
      if !published.load(Ordering::Relaxed) || !published.swap(false, Ordering::Acquire) {
        continue;
      }
      if predicate(self.get(index)) {
        return true;
      }
    }
    false
  }
}
unsafe impl<T: Send> Send for WeakQueue<T> {}
unsafe impl<T: Send + Sync> Sync for WeakQueue<T> {}

type Parker = ThreadParker<WeakQueue<Waker>>;

fn model(f: impl Fn() + Sync + Send + 'static) {
  let mut builder = loom::model::Builder::new();
  builder.preemption_bound = Some(2);
  builder.check(f);
}

/**
 * Shares a value with spawned threads without a reference count, whose atomics
 * loom would otherwise explore as interleavings unrelated to the parker.
 * Every thread holding the value must be joined before this drops.
 */
struct Static<T: 'static>(&'static T);
impl<T> Static<T> {
  fn new(value: T) -> Self {
    Self(Box::leak(Box::new(value)))
  }

  fn get(&self) -> &'static T {
    self.0
  }
}
impl<T> Deref for Static<T> {
  type Target = T;
  fn deref(&self) -> &T {
    self.0
  }
}
impl<T> Drop for Static<T> {
  fn drop(&mut self) {
    drop(unsafe { Box::from_raw(self.0 as *const T as *mut T) });
  }
}

struct Work {
  parker: Parker,
  count: AtomicUsize,
}
impl Work {
  fn new() -> Static<Self> {
    Static::new(Self {
      parker: Parker::new(),
      count: AtomicUsize::new(0),
    })
  }

  fn take(&self) -> Option<()> {
    let mut current = self.count.load(Ordering::Acquire);
    loop {
      if current == 0 {
        return None;
      }
      let Err(err) = self.count.compare_exchange(
        current,
        current - 1,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) else {
        return Some(());
      };
      current = err;
    }
  }

  fn wait(&self) {
    while self.parker.park_or_cancel(|| self.take()).is_none() {}
  }

  fn produce(&self) {
    self.count.fetch_add(1, Ordering::Release);
    self.parker.wake_once();
  }
}

fn spawn_waiter(work: &Static<Work>) -> thread::JoinHandle<()> {
  let work = work.get();
  thread::spawn(move || work.wait())
}

#[test]
fn waiter_receives_produced_work() {
  model(|| {
    let work = Work::new();
    let waiter = spawn_waiter(&work);

    work.produce();
    waiter.join().unwrap();
  });
}

#[test]
fn every_waiter_receives_work() {
  model(|| {
    let work = Work::new();
    let waiters = [spawn_waiter(&work), spawn_waiter(&work)];

    work.produce();
    work.produce();
    for waiter in waiters {
      waiter.join().unwrap();
    }
  });
}

#[test]
fn wake_all_releases_every_waiter() {
  model(|| {
    let parker = Static::new(Parker::new());
    let closed = Static::new(AtomicBool::new(false));
    let waiters = [0, 1].map(|_| {
      let parker = parker.get();
      let closed = closed.get();
      thread::spawn(move || {
        while parker
          .park_or_cancel(|| closed.load(Ordering::Acquire).then_some(()))
          .is_none()
        {}
      })
    });

    closed.store(true, Ordering::Release);
    parker.wake_all();
    for waiter in waiters {
      waiter.join().unwrap();
    }
  });
}

#[test]
fn stale_entry_does_not_steal_wake_from_other_waiter() {
  model(|| {
    let first = Work::new();
    let second = Work::new();
    let moving = {
      let first = first.get();
      let second = second.get();
      thread::spawn(move || {
        first.wait();
        second.wait();
      })
    };
    let staying = spawn_waiter(&first);

    moving.thread().unpark();
    first.produce();
    first.produce();
    second.produce();
    moving.join().unwrap();
    staying.join().unwrap();
  });
}

#[test]
fn spurious_unpark_does_not_lose_wake() {
  model(|| {
    let work = Work::new();
    let waiter = spawn_waiter(&work);
    let unparker = {
      let thread = waiter.thread().clone();
      thread::spawn(move || thread.unpark())
    };

    work.produce();
    unparker.join().unwrap();
    waiter.join().unwrap();
  });
}
