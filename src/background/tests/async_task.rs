use std::{
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
  thread::spawn,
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

struct Tracked(Arc<AtomicUsize>);
impl Drop for Tracked {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn test_fulfill_before_poll_is_ready() {
  let (tx, mut rx) = create_task::<usize>();
  let (waker, wakes) = counting_waker();
  tx.fulfill(42);
  assert!(matches!(poll(&mut rx, &waker), Poll::Ready(42)));
  assert_eq!(wakes.get(), 0);
}

#[test]
fn test_fulfill_after_pending_wakes_and_is_ready() {
  let (tx, mut rx) = create_task::<usize>();
  let (waker, wakes) = counting_waker();
  assert!(poll(&mut rx, &waker).is_pending());

  tx.fulfill(7);
  assert_eq!(wakes.get(), 1);
  assert!(matches!(poll(&mut rx, &waker), Poll::Ready(7)));
}

#[test]
fn test_repoll_with_same_waker_is_woken() {
  let (tx, mut rx) = create_task::<usize>();
  let (waker, wakes) = counting_waker();
  assert!(poll(&mut rx, &waker).is_pending());
  assert!(poll(&mut rx, &waker).is_pending());

  tx.fulfill(1);
  assert_eq!(wakes.get(), 1);
  assert!(matches!(poll(&mut rx, &waker), Poll::Ready(1)));
}

#[test]
fn test_fulfill_wakes_latest_waker() {
  let (tx, mut rx) = create_task::<usize>();
  let (first, _) = counting_waker();
  let (latest, wakes) = counting_waker();
  assert!(poll(&mut rx, &first).is_pending());
  assert!(poll(&mut rx, &latest).is_pending());

  tx.fulfill(3);
  assert_eq!(wakes.get(), 1);
  assert!(matches!(poll(&mut rx, &latest), Poll::Ready(3)));
}

#[test]
fn test_fulfill_from_other_thread_wakes() {
  let (tx, mut rx) = create_task::<usize>();
  let (waker, wakes) = counting_waker();
  assert!(poll(&mut rx, &waker).is_pending());

  spawn(move || tx.fulfill(5)).join().unwrap();
  assert_eq!(wakes.get(), 1);
  assert!(matches!(poll(&mut rx, &waker), Poll::Ready(5)));
}

#[test]
#[should_panic(expected = "sender disconnected")]
fn test_dropped_fulfiller_panics_on_poll() {
  let (tx, mut rx) = create_task::<usize>();
  let (waker, _) = counting_waker();
  drop(tx);
  let _ = poll(&mut rx, &waker);
}

#[test]
#[should_panic(expected = "sender disconnected")]
fn test_dropped_fulfiller_wakes_pending_receiver() {
  let (tx, mut rx) = create_task::<usize>();
  let (waker, wakes) = counting_waker();
  assert!(poll(&mut rx, &waker).is_pending());

  drop(tx);
  assert_eq!(wakes.get(), 1);
  let _ = poll(&mut rx, &waker);
}

#[test]
#[should_panic(expected = "sender disconnected")]
fn test_panicking_function_disconnects_receiver() {
  let (tx, mut rx) = create_task_with(|_: ()| -> usize { panic!("function failed") });
  let (waker, wakes) = counting_waker();
  assert!(poll(&mut rx, &waker).is_pending());

  assert!(spawn(move || tx.fulfill(())).join().is_err());
  assert_eq!(wakes.get(), 1);
  let _ = poll(&mut rx, &waker);
}

#[test]
fn test_received_value_is_dropped_once() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let (tx, mut rx) = create_task::<Tracked>();
  let (waker, _) = counting_waker();
  tx.fulfill(Tracked(dropped.clone()));

  let Poll::Ready(value) = poll(&mut rx, &waker) else {
    panic!("should be ready after fulfill");
  };
  drop(rx);
  assert_eq!(dropped.load(Ordering::SeqCst), 0);
  drop(value);
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn test_value_is_dropped_once_when_receiver_drops_after_fulfill() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = create_task::<Tracked>();
  tx.fulfill(Tracked(dropped.clone()));
  drop(rx);
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn test_value_is_dropped_once_when_fulfilled_after_receiver_drop() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = create_task::<Tracked>();
  drop(rx);
  tx.fulfill(Tracked(dropped.clone()));
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn test_function_transforms_input() {
  let (tx, mut rx) = create_task_with(|v: usize| v.to_string());
  let (waker, _) = counting_waker();
  tx.fulfill(7);
  let Poll::Ready(value) = poll(&mut rx, &waker) else {
    panic!("should be ready after fulfill");
  };
  assert_eq!(value, "7");
}

#[test]
fn test_function_runs_after_receiver_drop() {
  let called = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = {
    let called = called.clone();
    create_task_with(move |v: usize| {
      called.fetch_add(v, Ordering::SeqCst);
    })
  };
  drop(rx);
  tx.fulfill(3);
  assert_eq!(called.load(Ordering::SeqCst), 3);
}

#[test]
fn test_unfulfilled_function_is_dropped_without_running() {
  let called = Arc::new(AtomicUsize::new(0));
  let dropped = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = {
    let called = called.clone();
    let captured = Tracked(dropped.clone());
    create_task_with(move |_: ()| {
      let _captured = captured;
      called.fetch_add(1, Ordering::SeqCst);
    })
  };
  drop(tx);
  drop(rx);
  assert_eq!(called.load(Ordering::SeqCst), 0);
  assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn test_raw_round_trip_keeps_pair() {
  let (tx, rx) = create_task::<usize>();
  let tx = TaskFulfiller::into_raw(tx);
  let rx = AsyncTask::into_raw(rx);

  let tx = unsafe { TaskFulfiller::<usize>::from_raw(tx) };
  let mut rx = unsafe { AsyncTask::<usize>::from_raw(rx) };
  let (waker, wakes) = counting_waker();
  assert!(poll(&mut rx, &waker).is_pending());

  tx.fulfill(11);
  assert_eq!(wakes.get(), 1);
  assert!(matches!(poll(&mut rx, &waker), Poll::Ready(11)));
}
