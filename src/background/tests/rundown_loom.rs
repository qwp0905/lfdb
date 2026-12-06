use std::{future::Future, pin::pin, sync::Arc, task};

use loom::{cell::UnsafeCell, thread};

use super::*;
use crate::background::ThreadWaker;

/**
 * A closer woken while a release still holds the waker slot wakes itself until
 * the release finishes. An executor queues such a task behind the others, which
 * the yield stands for, or loom would starve the release forever. The yield
 * comes after the park because loom drops a pending unpark on yield.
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
    thread::yield_now();
  }
}

fn spawn_close(protection: &Arc<RundownProtection>) -> thread::JoinHandle<()> {
  let protection = protection.clone();
  thread::spawn(move || {
    wait_on(protection.close());
    assert!(protection.protect().is_none());
  })
}

struct Guarded {
  protection: Arc<RundownProtection>,
  value: UnsafeCell<usize>,
}
impl Guarded {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      protection: Arc::new(RundownProtection::new()),
      value: UnsafeCell::new(0),
    })
  }
}
unsafe impl Sync for Guarded {}
unsafe impl Send for Guarded {}

#[test]
fn close_returns_after_concurrent_release() {
  loom::model(|| {
    let protection = Arc::new(RundownProtection::new());
    let guard = protection.protect_owned().unwrap();
    let holder = thread::spawn(move || drop(guard));
    let closer = spawn_close(&protection);

    holder.join().unwrap();
    closer.join().unwrap();
  });
}

#[test]
fn close_waits_for_every_guard() {
  loom::model(|| {
    let protection = Arc::new(RundownProtection::new());
    let holders: Vec<_> = (0..2)
      .map(|_| {
        let guard = protection.protect_owned().unwrap();
        thread::spawn(move || drop(guard))
      })
      .collect();
    let closer = spawn_close(&protection);

    for holder in holders {
      holder.join().unwrap();
    }
    closer.join().unwrap();
  });
}

#[test]
fn close_sees_writes_made_under_guard() {
  loom::model(|| {
    let guarded = Guarded::new();
    let guard = guarded.protection.protect_owned().unwrap();
    let holder = {
      let guarded = guarded.clone();
      thread::spawn(move || {
        guarded.value.with_mut(|v| unsafe { *v += 1 });
        drop(guard);
      })
    };
    let closer = {
      let guarded = guarded.clone();
      thread::spawn(move || {
        wait_on(guarded.protection.close());
        assert_eq!(guarded.value.with(|v| unsafe { *v }), 1);
      })
    };

    holder.join().unwrap();
    closer.join().unwrap();
  });
}

#[test]
fn close_returns_while_guards_race_to_enter() {
  loom::model(|| {
    let protection = Arc::new(RundownProtection::new());
    let entrant = {
      let protection = protection.clone();
      thread::spawn(move || drop(protection.protect()))
    };
    let closer = spawn_close(&protection);

    entrant.join().unwrap();
    closer.join().unwrap();
  });
}
