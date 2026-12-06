use std::{
  future::Future,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::Pin,
  sync::{atomic::Ordering, Arc},
  task::{Context, Poll, Wake, Waker},
};

use loom::{
  sync::atomic::AtomicUsize,
  thread::{self, JoinHandle},
};

use super::*;

struct WakeCounter(AtomicUsize);
impl WakeCounter {
  fn get(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}
impl Wake for WakeCounter {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }
  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

fn counting_waker() -> (Waker, Arc<WakeCounter>) {
  let counter = Arc::new(WakeCounter(AtomicUsize::new(0)));
  (Waker::from(counter.clone()), counter)
}

fn poll<T>(task: &mut AsyncTask<T>, waker: &Waker) -> Poll<T> {
  Pin::new(task).poll(&mut Context::from_waker(waker))
}

/**
 * Loom only lets the other side finish before a poll starts when that poll runs on
 * a spawned thread, so every racing poll goes through here.
 */
fn spawn_poll<T: Send + 'static>(
  mut task: AsyncTask<T>,
  waker: Waker,
) -> JoinHandle<(AsyncTask<T>, Waker, Poll<T>)> {
  thread::spawn(move || {
    let result = poll(&mut task, &waker);
    (task, waker, result)
  })
}

#[test]
fn pending_poll_is_woken_by_fulfill() {
  loom::model(|| {
    let probe = loom::sync::Arc::new(());
    let (tx, rx) = create_task();
    let (waker, wakes) = counting_waker();
    let sender = {
      let probe = probe.clone();
      thread::spawn(move || tx.fulfill(probe))
    };

    let receiver = spawn_poll(rx, waker);
    sender.join().unwrap();
    let (mut rx, waker, mut result) = receiver.join().unwrap();
    if result.is_pending() {
      assert_eq!(wakes.get(), 1);
      result = poll(&mut rx, &waker);
    }
    let Poll::Ready(received) = result else {
      panic!("should be ready after wake");
    };

    assert!(loom::sync::Arc::ptr_eq(&received, &probe));
    drop(received);
    assert_eq!(loom::sync::Arc::strong_count(&probe), 1);
  });
}

#[test]
fn swapped_waker_is_woken_by_fulfill() {
  loom::model(|| {
    let (tx, mut rx) = create_task::<usize>();
    let (first, _) = counting_waker();
    let (latest, wakes) = counting_waker();
    assert!(poll(&mut rx, &first).is_pending());

    let sender = thread::spawn(move || tx.fulfill(7));
    let receiver = spawn_poll(rx, latest);
    sender.join().unwrap();
    let (mut rx, latest, result) = receiver.join().unwrap();
    if let Poll::Ready(value) = result {
      return assert_eq!(value, 7);
    }

    assert_eq!(wakes.get(), 1);
    assert!(matches!(poll(&mut rx, &latest), Poll::Ready(7)));
  });
}

#[test]
fn same_waker_repoll_is_woken_by_fulfill() {
  loom::model(|| {
    let (tx, mut rx) = create_task::<usize>();
    let (waker, wakes) = counting_waker();
    assert!(poll(&mut rx, &waker).is_pending());

    let sender = thread::spawn(move || tx.fulfill(7));
    let receiver = spawn_poll(rx, waker);
    sender.join().unwrap();
    let (mut rx, waker, result) = receiver.join().unwrap();
    if let Poll::Ready(value) = result {
      return assert_eq!(value, 7);
    }

    assert_eq!(wakes.get(), 1);
    assert!(matches!(poll(&mut rx, &waker), Poll::Ready(7)));
  });
}

#[test]
fn pending_poll_is_woken_by_fulfiller_drop() {
  loom::model(|| {
    let (tx, mut rx) = create_task::<usize>();
    let (waker, wakes) = counting_waker();
    let sender = thread::spawn(move || drop(tx));
    let receiver = thread::spawn(move || {
      let result = catch_unwind(AssertUnwindSafe(|| poll(&mut rx, &waker)));
      (rx, waker, result.is_ok_and(|r| r.is_pending()))
    });

    sender.join().unwrap();
    let (mut rx, waker, pending) = receiver.join().unwrap();
    if !pending {
      return;
    }

    assert_eq!(wakes.get(), 1);
    assert!(catch_unwind(AssertUnwindSafe(|| poll(&mut rx, &waker))).is_err());
  });
}

#[test]
fn value_is_dropped_once_when_receiver_drops() {
  loom::model(|| {
    let probe = loom::sync::Arc::new(());
    let (tx, rx) = create_task();
    let sender = {
      let probe = probe.clone();
      thread::spawn(move || tx.fulfill(probe))
    };
    let receiver = thread::spawn(move || drop(rx));

    sender.join().unwrap();
    receiver.join().unwrap();

    assert_eq!(loom::sync::Arc::strong_count(&probe), 1);
  });
}
