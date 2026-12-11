use std::{
  future::Future,
  pin::pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
  thread::spawn,
};

use super::*;
use crate::background::{block_on, create_task, AsyncTask};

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

struct Tracked(Arc<AtomicUsize>);
impl Drop for Tracked {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn test_empty_select_returns_none() {
  let mut select = Select::<AsyncTask<usize>>::new();
  assert!(block_on(select.select()).is_none());
}

#[test]
fn test_ready_task_is_selected_and_rest_remain() {
  let (_pending, rx1) = create_task::<usize>();
  let (tx2, rx2) = create_task::<usize>();
  let mut select = Select::new();
  select.push(rx1);
  select.push(rx2);

  tx2.fulfill(2);
  assert_eq!(block_on(select.select()), Some(2));
  assert_eq!(select.len(), 1);
}

#[test]
fn test_pending_select_is_woken_by_any_task() {
  let (_pending, rx1) = create_task::<usize>();
  let (tx2, rx2) = create_task::<usize>();
  let mut select = Select::new();
  select.push(rx1);
  select.push(rx2);

  let (waker, wakes) = counting_waker();
  let mut context = Context::from_waker(&waker);
  let mut selecting = pin!(select.select());
  assert!(selecting.as_mut().poll(&mut context).is_pending());

  tx2.fulfill(2);
  assert_eq!(wakes.get(), 1);
  assert!(matches!(
    selecting.as_mut().poll(&mut context),
    Poll::Ready(Some(2))
  ));
}

#[test]
fn test_every_result_is_selected_once() {
  const N: usize = 4;
  let mut select = Select::with_capacity(N);
  let mut senders = Vec::with_capacity(N);
  for _ in 0..N {
    let (tx, rx) = create_task::<usize>();
    select.push(rx);
    senders.push(tx);
  }

  spawn(move || {
    for (i, tx) in senders.into_iter().enumerate().rev() {
      tx.fulfill(i);
    }
  });

  let mut results = Vec::with_capacity(N);
  while let Some(result) = block_on(select.select()) {
    results.push(result);
  }
  results.sort();
  assert_eq!(results, (0..N).collect::<Vec<_>>());
}

#[test]
fn test_tasks_beyond_capacity_are_selected_once() {
  const CAPACITY: usize = 2;
  const TOTAL: usize = CAPACITY * 3;
  let mut select = Select::with_capacity(CAPACITY);
  let mut senders = Vec::with_capacity(TOTAL);
  for _ in 0..TOTAL {
    let (tx, rx) = create_task::<usize>();
    select.push(rx);
    senders.push(tx);
  }
  assert_eq!(select.len(), TOTAL);

  for (i, tx) in senders.into_iter().enumerate().rev() {
    tx.fulfill(i);
  }

  let mut results = Vec::with_capacity(TOTAL);
  while let Some(result) = block_on(select.select()) {
    results.push(result);
  }
  results.sort();
  assert_eq!(results, (0..TOTAL).collect::<Vec<_>>());
}

#[test]
fn test_dropped_select_releases_values() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let mut select = Select::new();
  let mut senders = Vec::new();
  for _ in 0..4 {
    let (tx, rx) = create_task::<Tracked>();
    select.push(rx);
    senders.push(tx);
  }

  let late = senders.split_off(2);
  for tx in senders {
    tx.fulfill(Tracked(dropped.clone()));
  }
  drop(select);
  for tx in late {
    tx.fulfill(Tracked(dropped.clone()));
  }
  assert_eq!(dropped.load(Ordering::SeqCst), 4);
}
