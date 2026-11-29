use loom::{
  cell::UnsafeCell,
  sync::{
    atomic::{AtomicBool, AtomicUsize},
    Arc,
  },
  thread,
};

use super::*;

struct Payload {
  value: UnsafeCell<usize>,
  drops: Arc<AtomicUsize>,
}
impl Payload {
  fn new(id: usize, drops: &Arc<AtomicUsize>) -> Self {
    let value = UnsafeCell::new(0);
    value.with_mut(|v| unsafe { *v = id });
    Self {
      value,
      drops: drops.clone(),
    }
  }

  fn read(&self) -> usize {
    self.value.with(|v| unsafe { *v })
  }
}
impl Drop for Payload {
  fn drop(&mut self) {
    // A read that outlives the node races with this write.
    self.value.with_mut(|v| unsafe { *v = usize::MAX });
    self.drops.fetch_add(1, Ordering::Relaxed);
  }
}
unsafe impl Send for Payload {}
unsafe impl Sync for Payload {}

fn model(f: impl Fn() + Sync + Send + 'static) {
  let mut builder = loom::model::Builder::new();
  builder.preemption_bound = Some(2);
  builder.check(f);
}

fn drain(queue: &MsQueue<Payload>) -> Vec<usize> {
  std::iter::from_fn(|| queue.pop().map(|p| p.read())).collect()
}

fn pop_read(queue: &MsQueue<Payload>) -> Option<usize> {
  let mut seen = None;
  queue.pop_until(|payload| {
    seen = Some(payload.read());
    true
  });
  seen
}

#[test]
fn pushed_value_is_visible_to_popper() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      thread::spawn(move || queue.push(Payload::new(1, &drops)))
    };

    let popped = pop_read(&queue);
    pusher.join().unwrap();

    let rest = drain(&queue);
    assert_eq!(popped.into_iter().chain(rest).collect::<Vec<_>>(), [1]);
  });
}

#[test]
fn single_producer_values_are_delivered_once_in_order() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      thread::spawn(move || {
        queue.push(Payload::new(1, &drops));
        queue.push(Payload::new(2, &drops));
      })
    };

    let first = queue.pop().map(|p| p.read());
    let second = queue.pop().map(|p| p.read());
    pusher.join().unwrap();

    let rest = drain(&queue);
    let seen = first.into_iter().chain(second).chain(rest);
    assert_eq!(seen.collect::<Vec<_>>(), [1, 2]);
  });
}

#[test]
fn completed_push_is_seen_by_later_pop() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pushed = Arc::new(AtomicBool::new(false));
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      let pushed = pushed.clone();
      thread::spawn(move || {
        queue.push(Payload::new(1, &drops));
        pushed.store(true, Ordering::Release);
      })
    };

    if pushed.load(Ordering::Acquire) {
      assert_eq!(pop_read(&queue), Some(1));
    }
    pusher.join().unwrap();
  });
}

#[test]
fn racing_first_pushes_keep_both_values() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      thread::spawn(move || queue.push(Payload::new(1, &drops)))
    };

    queue.push(Payload::new(2, &drops));
    pusher.join().unwrap();

    let mut seen = drain(&queue);
    seen.sort();
    assert_eq!(seen, [1, 2]);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
  });
}

#[test]
fn dropped_queue_releases_remaining_values_once() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      thread::spawn(move || queue.push(Payload::new(1, &drops)))
    };

    queue.push(Payload::new(2, &drops));
    pusher.join().unwrap();

    drop(queue);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
  });
}

#[test]
fn push_guard_keeps_value_after_queue_drop() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      thread::spawn(move || {
        let guard = unsafe { queue.push_ref(Payload::new(1, &drops)) };
        drop(queue);
        guard.read()
      })
    };

    let popped = pop_read(&queue);
    drop(queue);

    assert_eq!(pusher.join().unwrap(), 1);
    assert!(popped.is_none_or(|value| value == 1));
    assert_eq!(drops.load(Ordering::Relaxed), 1);
  });
}

#[test]
fn push_guard_keeps_value_after_node_is_passed() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    let pusher = {
      let queue = queue.clone();
      let drops = drops.clone();
      thread::spawn(move || {
        let guard = unsafe { queue.push_ref(Payload::new(1, &drops)) };
        guard.read()
      })
    };

    let popped = pop_read(&queue);
    queue.push(Payload::new(2, &drops));
    let passed = pop_read(&queue);
    for _ in 0..3 {
      pin().flush();
    }

    assert_eq!(pusher.join().unwrap(), 1);
    assert!(popped.is_none_or(|value| value == 1));
    assert!(passed.is_some());
  });
}

#[test]
fn value_seen_by_pop_outlives_concurrent_pop_passing_it() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(MsQueue::new());
    queue.push(Payload::new(1, &drops));
    queue.push(Payload::new(2, &drops));
    let popper = {
      let queue = queue.clone();
      thread::spawn(move || pop_read(&queue))
    };

    let mine = pop_read(&queue);
    for _ in 0..3 {
      pin().flush();
    }

    let mut seen = [mine, popper.join().unwrap()];
    seen.sort();
    assert_eq!(seen, [Some(1), Some(2)]);
  });
}
