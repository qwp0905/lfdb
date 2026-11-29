use std::sync::Arc;

use super::*;

fn lock() -> RwMutex {
  RwMutex::new()
}

#[test]
fn unlocked_lock_admits_reader_and_writer() {
  let lock = lock();
  assert!(lock.try_read().is_some());
  assert!(lock.try_write().is_some());
}

#[test]
fn reader_excludes_writer() {
  let lock = lock();
  let _reader = lock.try_read().unwrap();
  assert!(lock.try_write().is_none());
}

#[test]
fn writer_excludes_readers_and_writers() {
  let lock = lock();
  let _writer = lock.try_write().unwrap();
  assert!(lock.try_read().is_none());
  assert!(lock.try_write().is_none());
}

#[test]
fn readers_share_the_lock() {
  let lock = lock();
  let readers: Vec<_> = (0..3).map(|_| lock.try_read()).collect();
  assert!(readers.iter().all(Option::is_some));
}

#[test]
fn writer_waits_for_every_reader() {
  let lock = lock();
  let first = lock.try_read().unwrap();
  let second = lock.try_read().unwrap();

  drop(first);
  assert!(lock.try_write().is_none());

  drop(second);
  assert!(lock.try_write().is_some());
}

#[test]
fn released_writer_admits_reader_and_writer() {
  let lock = lock();
  drop(lock.try_write().unwrap());
  assert!(lock.try_read().is_some());
  assert!(lock.try_write().is_some());
}

#[test]
fn downgraded_writer_admits_readers_but_not_writers() {
  let lock = lock();
  let reader = lock.try_write().unwrap().downgrade();
  assert!(!lock.is_write_locked());
  assert!(lock.try_read().is_some());
  assert!(lock.try_write().is_none());

  drop(reader);
  assert!(lock.try_write().is_some());
}

#[test]
fn only_last_reader_reports_last_release() {
  let lock = lock();
  let first = lock.try_read().unwrap();
  let second = lock.try_read().unwrap();
  assert!(!first.drop_in_place());
  assert!(second.drop_in_place());
}

#[test]
fn owned_reader_holds_lock_until_dropped() {
  let lock = Arc::new(lock());
  let reader = lock.try_read_owned().unwrap();
  assert!(lock.try_write().is_none());

  drop(reader);
  assert!(lock.try_write().is_some());
}

#[test]
fn uncontended_blocking_calls_return_immediately() {
  let lock = lock();
  drop(lock.read());
  let writer = lock.write();
  assert!(lock.is_write_locked());

  drop(writer);
  assert!(!lock.is_write_locked());
}
