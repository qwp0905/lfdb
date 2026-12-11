use std::{array::from_fn, future::Future, pin::pin};

use loom::{
  cell::UnsafeCell,
  sync::atomic::{AtomicBool, AtomicUsize},
  thread,
};

use super::*;
use crate::background::ThreadWaker;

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
 * Parks right after every pending poll, with no backoff, because each poll of
 * `poll_with` pushes an entry and spinning re-polls would only multiply
 * interleavings. Spurious wakeups come from explicit unparks instead.
 */
fn wait_on<T>(future: impl Future<Output = T>) -> T {
  let mut future = pin!(future);
  let waker = ThreadWaker::init();
  let mut context = task::Context::from_waker(&waker);
  loop {
    if let task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
      return value;
    }
    ThreadWaker::park();
  }
}

/**
 * Shares a value with spawned threads without a reference count, whose atomics
 * loom would otherwise explore as interleavings unrelated to the parker.
 * Every thread holding the value must be joined before this drops. A failed
 * execution unwinds after loom has torn down, where the parker's drop cannot
 * touch its atomics, so the value is leaked to let the failure surface.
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
    if std::thread::panicking() {
      return;
    }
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

  async fn wait(&self) {
    while self.parker.poll_with(|| self.take()).await.is_none() {}
  }

  fn produce(&self) {
    self.count.fetch_add(1, Ordering::Release);
    self.parker.wake_once();
  }
}

fn spawn_waiter(work: &Static<Work>) -> thread::JoinHandle<()> {
  let work = work.get();
  thread::spawn(move || wait_on(work.wait()))
}

fn spawn_producer(work: &Static<Work>, count: usize) -> thread::JoinHandle<()> {
  let work = work.get();
  thread::spawn(move || {
    for _ in 0..count {
      work.produce();
    }
  })
}

#[test]
fn waiter_receives_produced_work() {
  model(|| {
    let work = Work::new();
    let waiter = spawn_waiter(&work);
    let producer = spawn_producer(&work, 1);

    producer.join().unwrap();
    waiter.join().unwrap();
  });
}

#[test]
fn every_waiter_receives_work() {
  model(|| {
    let work = Work::new();
    let waiters = [spawn_waiter(&work), spawn_waiter(&work)];
    let producers = [spawn_producer(&work, 1), spawn_producer(&work, 1)];

    for producer in producers {
      producer.join().unwrap();
    }
    for waiter in waiters {
      waiter.join().unwrap();
    }
  });
}

/**
 * The producer takes its own work back right after waking a waiter, as a fast
 * path acquire would, so the woken waiter finds nothing and must go back to
 * sleep instead of handing the wake to the other sleeping waiter.
 */
#[test]
fn barged_wake_does_not_circulate() {
  model(|| {
    let work = Work::new();
    let waiters = [spawn_waiter(&work), spawn_waiter(&work)];
    let producer = {
      let work = work.get();
      thread::spawn(move || {
        work.produce();
        let barged = work.take().is_some();
        work.produce();
        if barged {
          work.produce();
        }
      })
    };

    producer.join().unwrap();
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
        wait_on(async {
          while parker
            .poll_with(|| closed.load(Ordering::Acquire).then_some(()))
            .await
            .is_none()
          {}
        })
      })
    });
    let closer = {
      let parker = parker.get();
      let closed = closed.get();
      thread::spawn(move || {
        closed.store(true, Ordering::Release);
        parker.wake_all();
      })
    };

    closer.join().unwrap();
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
        wait_on(first.wait());
        wait_on(second.wait());
      })
    };
    let staying = spawn_waiter(&first);
    let producer = {
      let moving = moving.thread().clone();
      let first = first.get();
      let second = second.get();
      thread::spawn(move || {
        moving.unpark();
        first.produce();
        first.produce();
        second.produce();
      })
    };

    producer.join().unwrap();
    moving.join().unwrap();
    staying.join().unwrap();
  });
}

#[test]
fn spurious_wake_does_not_lose_wake() {
  model(|| {
    let work = Work::new();
    let waiter = spawn_waiter(&work);
    let unparker = {
      let thread = waiter.thread().clone();
      thread::spawn(move || thread.unpark())
    };
    let producer = spawn_producer(&work, 1);

    unparker.join().unwrap();
    producer.join().unwrap();
    waiter.join().unwrap();
  });
}

/**
 * The cancelled waiter models an acquire dropped mid-wait: work it already took
 * goes back, as a dropped permit would be released, so the other waiter is owed
 * exactly one wake either way.
 */
#[test]
fn cancelled_waiter_forwards_wake() {
  model(|| {
    let work = Work::new();
    let cancelled = {
      let work = work.get();
      thread::spawn(move || {
        let mut waiting = pin!(work.wait());
        let mut context = task::Context::from_waker(task::Waker::noop());
        if waiting.as_mut().poll(&mut context).is_ready() {
          work.produce();
        }
      })
    };
    let waiter = spawn_waiter(&work);
    let producer = spawn_producer(&work, 1);

    cancelled.join().unwrap();
    producer.join().unwrap();
    waiter.join().unwrap();
  });
}

#[test]
fn repoll_with_new_waker_is_woken() {
  model(|| {
    let work = Work::new();
    let waiter = {
      let work = work.get();
      thread::spawn(move || {
        let mut waiting = pin!(work.wait());
        let mut context = task::Context::from_waker(task::Waker::noop());
        if waiting.as_mut().poll(&mut context).is_ready() {
          return;
        }
        wait_on(waiting);
      })
    };
    let producer = spawn_producer(&work, 1);

    producer.join().unwrap();
    waiter.join().unwrap();
  });
}
