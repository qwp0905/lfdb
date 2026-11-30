use std::sync::Arc;

use loom::{cell::UnsafeCell, thread};

use super::*;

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

    protection.close();
    holder.join().unwrap();

    assert!(protection.protect().is_none());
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

    protection.close();
    for holder in holders {
      holder.join().unwrap();
    }

    assert!(protection.protect().is_none());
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

    guarded.protection.close();

    assert_eq!(guarded.value.with(|v| unsafe { *v }), 1);
    holder.join().unwrap();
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

    protection.close();
    entrant.join().unwrap();

    assert!(protection.protect().is_none());
  });
}
