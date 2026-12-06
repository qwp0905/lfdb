use std::sync::Arc;

use loom::{sync::atomic::AtomicBool, thread};

use super::*;

/**
 * Flags are relaxed so that only the waker's own ordering keeps the registrant
 * from missing a flag raised before its wake.
 */
struct Shared {
  atomic: AtomicWaker,
  first: AtomicBool,
  second: AtomicBool,
}
impl Shared {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      atomic: AtomicWaker::new(),
      first: AtomicBool::new(false),
      second: AtomicBool::new(false),
    })
  }

  fn raise(&self, flag: &AtomicBool) {
    flag.store(true, Ordering::Relaxed);
    self.atomic.wake();
  }

  /**
   * A registrant that meets a wake in progress wakes itself until the waker
   * finishes. An executor queues such a task behind the others, which the yield
   * stands for, or loom would starve the waker forever. The yield comes after
   * the park because loom drops a pending unpark on yield, while the register
   * that follows it acquires every wake that unpark came from.
   */
  fn wait_until(&self, done: impl Fn(&Self) -> bool) {
    let waker = ThreadWaker::init();
    loop {
      self.atomic.register(&waker);
      if done(self) {
        return;
      }
      ThreadWaker::park();
      thread::yield_now();
    }
  }
}

fn first_raised(shared: &Shared) -> bool {
  shared.first.load(Ordering::Relaxed)
}

fn both_raised(shared: &Shared) -> bool {
  shared.first.load(Ordering::Relaxed) && shared.second.load(Ordering::Relaxed)
}

#[test]
fn wake_after_raise_is_seen() {
  loom::model(|| {
    let shared = Shared::new();
    let registrant = {
      let shared = shared.clone();
      thread::spawn(move || shared.wait_until(first_raised))
    };
    let raiser = {
      let shared = shared.clone();
      thread::spawn(move || shared.raise(&shared.first))
    };

    raiser.join().unwrap();
    registrant.join().unwrap();
  });
}

#[test]
fn concurrent_wakers_do_not_lose_wake() {
  loom::model(|| {
    let shared = Shared::new();
    let registrant = {
      let shared = shared.clone();
      thread::spawn(move || shared.wait_until(both_raised))
    };
    let raisers = [0, 1].map(|index| {
      let shared = shared.clone();
      thread::spawn(move || {
        let flag = [&shared.first, &shared.second][index];
        shared.raise(flag);
      })
    });

    for raiser in raisers {
      raiser.join().unwrap();
    }
    registrant.join().unwrap();
  });
}

#[test]
fn spurious_unpark_does_not_lose_wake() {
  loom::model(|| {
    let shared = Shared::new();
    let registrant = {
      let shared = shared.clone();
      thread::spawn(move || shared.wait_until(first_raised))
    };
    let unparker = {
      let thread = registrant.thread().clone();
      thread::spawn(move || thread.unpark())
    };
    let raiser = {
      let shared = shared.clone();
      thread::spawn(move || shared.raise(&shared.first))
    };

    unparker.join().unwrap();
    raiser.join().unwrap();
    registrant.join().unwrap();
  });
}

#[test]
fn wake_reaches_replaced_waker() {
  loom::model(|| {
    let shared = Shared::new();
    let registrant = {
      let shared = shared.clone();
      thread::spawn(move || {
        shared.atomic.register(Waker::noop());
        shared.wait_until(first_raised);
      })
    };
    let raiser = {
      let shared = shared.clone();
      thread::spawn(move || shared.raise(&shared.first))
    };

    raiser.join().unwrap();
    registrant.join().unwrap();
  });
}
