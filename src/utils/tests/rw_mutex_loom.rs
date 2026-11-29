use std::{array::from_fn, ops::Deref};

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

/**
 * Shares a value with spawned threads without a reference count, whose atomics
 * loom would otherwise explore as interleavings unrelated to the lock.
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

/**
 * Loom did not run a spawned thread ahead of the main thread's release on its
 * own, so scenarios that need a waiter to block first yield before releasing.
 */
fn let_waiters_block() {
  thread::yield_now();
}

fn model(f: impl Fn() + Sync + Send + 'static) {
  let mut builder = loom::model::Builder::new();
  builder.preemption_bound = Some(2);
  builder.check(f);
}

struct Guarded {
  lock: RwMutex<WeakQueue<Waker>>,
  value: UnsafeCell<usize>,
}
impl Guarded {
  fn new() -> Static<Self> {
    Static::new(Self {
      lock: RwMutex::new(),
      value: UnsafeCell::new(0),
    })
  }

  fn value(&self) -> usize {
    self.value.with(|v| unsafe { *v })
  }

  fn increment(&self) {
    self.value.with_mut(|v| unsafe { *v += 1 });
  }

  fn spawn_writer(shared: &Static<Self>) -> thread::JoinHandle<()> {
    let shared = shared.get();
    thread::spawn(move || {
      let _writer = shared.lock.write();
      shared.increment();
    })
  }

  fn spawn_reader(shared: &Static<Self>) -> thread::JoinHandle<usize> {
    let shared = shared.get();
    thread::spawn(move || {
      let _reader = shared.lock.read();
      shared.value()
    })
  }
}
unsafe impl Sync for Guarded {}

#[test]
fn waiting_writer_acquires_after_last_reader_releases() {
  model(|| {
    let shared = Guarded::new();
    let reader = shared.lock.read();
    let writer = Guarded::spawn_writer(&shared);

    assert_eq!(shared.value(), 0);
    let_waiters_block();
    drop(reader);
    writer.join().unwrap();

    let _reader = shared.lock.read();
    assert_eq!(shared.value(), 1);
  });
}

#[test]
fn waiting_reader_sees_writes_of_released_writer() {
  model(|| {
    let shared = Guarded::new();
    let writer = shared.lock.write();
    let reader = Guarded::spawn_reader(&shared);

    shared.increment();
    let_waiters_block();
    drop(writer);
    assert_eq!(reader.join().unwrap(), 1);
  });
}

#[test]
fn downgrade_admits_waiting_reader() {
  model(|| {
    let shared = Guarded::new();
    let writer = shared.lock.write();
    let reader = Guarded::spawn_reader(&shared);

    shared.increment();
    let_waiters_block();
    let downgraded = writer.downgrade();
    assert_eq!(reader.join().unwrap(), 1);
    drop(downgraded);
  });
}

#[test]
fn released_writer_passes_turn_to_next_waiting_writer() {
  model(|| {
    let shared = Guarded::new();
    let reader = shared.lock.read();
    let writers = [
      Guarded::spawn_writer(&shared),
      Guarded::spawn_writer(&shared),
    ];

    let_waiters_block();
    drop(reader);
    for writer in writers {
      writer.join().unwrap();
    }

    let _reader = shared.lock.read();
    assert_eq!(shared.value(), 2);
  });
}

#[test]
fn writers_exclude_each_other() {
  model(|| {
    let shared = Guarded::new();
    let writer = Guarded::spawn_writer(&shared);

    {
      let _writer = shared.lock.write();
      shared.increment();
      let_waiters_block();
    }
    writer.join().unwrap();

    let _reader = shared.lock.read();
    assert_eq!(shared.value(), 2);
  });
}

#[test]
fn only_one_concurrent_release_is_last() {
  model(|| {
    let shared = Guarded::new();
    let first = shared.get().lock.read();
    let second = shared.lock.read();

    let other = thread::spawn(move || first.drop_in_place());
    let last = second.drop_in_place() as usize + other.join().unwrap() as usize;

    assert_eq!(last, 1);
    assert!(shared.lock.try_write().is_some());
  });
}
