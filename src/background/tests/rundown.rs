use std::{
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use super::*;
use crate::background::block_on;

const TIMEOUT: Duration = Duration::from_secs(5);

/**
 * A lost wake leaves `close` waiting forever, and a waiting thread cannot be
 * stopped, so it runs apart and is awaited with a bound to report a failure
 * instead of hanging.
 */
fn spawn_close(protection: &Arc<RundownProtection>) -> mpsc::Receiver<()> {
  let (tx, rx) = mpsc::channel();
  let protection = protection.clone();
  thread::spawn(move || {
    block_on(protection.close());
    let _ = tx.send(());
  });
  rx
}

fn is_waiting(closing: &mpsc::Receiver<()>) -> bool {
  closing.recv_timeout(Duration::from_millis(100)).is_err()
}

fn finished(closing: &mpsc::Receiver<()>) {
  closing.recv_timeout(TIMEOUT).expect("close did not finish");
}

#[test]
fn open_protection_admits_guards() {
  let protection = Arc::new(RundownProtection::new());
  assert!(protection.protect().is_some());
  assert!(protection.protect_owned().is_some());
}

#[test]
fn close_without_guards_returns() {
  let protection = Arc::new(RundownProtection::new());
  finished(&spawn_close(&protection));
}

#[test]
fn closed_protection_refuses_guards() {
  let protection = Arc::new(RundownProtection::new());
  block_on(protection.close());
  assert!(protection.protect().is_none());
  assert!(protection.protect_owned().is_none());
}

#[test]
fn close_waits_for_guard() {
  let protection = Arc::new(RundownProtection::new());
  let guard = protection.protect().unwrap();

  let closing = spawn_close(&protection);
  assert!(is_waiting(&closing));
  drop(guard);

  finished(&closing);
}

#[test]
fn close_waits_for_owned_guard_released_elsewhere() {
  let protection = Arc::new(RundownProtection::new());
  let guard = protection.protect_owned().unwrap();

  let closing = spawn_close(&protection);
  assert!(is_waiting(&closing));
  thread::spawn(move || drop(guard)).join().unwrap();

  finished(&closing);
}

#[test]
fn close_waits_for_every_guard() {
  let protection = Arc::new(RundownProtection::new());
  let first = protection.protect().unwrap();
  let second = protection.protect_owned().unwrap();

  let closing = spawn_close(&protection);
  drop(first);
  assert!(is_waiting(&closing));
  drop(second);

  finished(&closing);
}

#[test]
fn try_close_succeeds_only_without_guards() {
  let protection = RundownProtection::new();
  let guard = protection.protect().unwrap();
  assert!(!protection.try_close());

  drop(guard);
  assert!(protection.try_close());
  assert!(protection.is_closed());
  assert!(protection.protect().is_none());
}

#[test]
fn repeated_close_returns() {
  let protection = Arc::new(RundownProtection::new());
  block_on(protection.close());
  finished(&spawn_close(&protection));
}
