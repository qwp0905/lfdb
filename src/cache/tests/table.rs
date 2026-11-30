use std::{
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use super::*;

const TABLE: TableId = 1;
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
enum Outcome {
  Hit(BlockId),
  Evicted { block_id: BlockId, evicted: bool },
}
impl Outcome {
  fn commit(acquired: Acquired<'_>) -> Self {
    match acquired {
      Acquired::Hit(block_id, _) => Self::Hit(block_id),
      Acquired::Evicted(guard) => {
        let outcome = Self::Evicted {
          block_id: guard.get_block_id(),
          evicted: guard.is_evicted(),
        };
        drop(guard.commit());
        outcome
      }
    }
  }
}

/**
 * A lost wake leaves the acquire waiting forever, and a waiting thread cannot be
 * stopped, so it runs apart and is awaited with a bound to report a failure
 * instead of hanging.
 */
fn spawn_acquire(table: &Arc<MappingTable>, pointer: Pointer) -> mpsc::Receiver<Outcome> {
  let (tx, rx) = mpsc::channel();
  let table = table.clone();
  thread::spawn(move || {
    let _ = tx.send(Outcome::commit(table.acquire(TABLE, pointer)));
  });
  rx
}

fn finished(waiter: &mpsc::Receiver<Outcome>) -> Outcome {
  waiter
    .recv_timeout(TIMEOUT)
    .expect("acquire did not finish")
}

fn is_waiting(waiter: &mpsc::Receiver<Outcome>) -> bool {
  waiter.recv_timeout(Duration::from_millis(100)).is_err()
}

fn acquire_within(table: &Arc<MappingTable>, pointer: Pointer) -> Outcome {
  finished(&spawn_acquire(table, pointer))
}

fn reserve(table: &MappingTable, pointer: Pointer) -> EvictionGuard<'_> {
  let Acquired::Evicted(guard) = table.acquire(TABLE, pointer) else {
    panic!("pointer {pointer} is expected to miss");
  };
  guard
}

#[test]
fn test_mapping_table_commit_then_hit() {
  let table = MappingTable::new(1, 1);
  let Outcome::Evicted { block_id, evicted } = Outcome::commit(table.acquire(TABLE, 0))
  else {
    panic!("first acquire must miss");
  };
  assert!(!evicted);

  assert_eq!(
    Outcome::commit(table.acquire(TABLE, 0)),
    Outcome::Hit(block_id)
  );
}

#[test]
fn test_mapping_table_rollback_fresh_slot() {
  let table = MappingTable::new(1, 1);
  let guard = reserve(&table, 0);
  assert!(!guard.is_evicted());
  let block_id = guard.get_block_id();
  drop(guard);

  let guard = reserve(&table, 0);
  assert_eq!(guard.get_block_id(), block_id);
  assert!(!guard.is_evicted());
}

#[test]
fn test_mapping_table_rollback_evicted_slot() {
  let table = Arc::new(MappingTable::new(1, 1));
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0)) else {
    panic!("first acquire must miss");
  };

  let guard = reserve(&table, 1);
  assert!(guard.is_evicted());
  drop(guard);

  assert_eq!(
    acquire_within(&table, 1),
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
  assert_eq!(
    acquire_within(&table, 0),
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
}

#[test]
fn test_mapping_table_rollback_keeps_evicted_key_reachable() {
  let table = Arc::new(MappingTable::new(1, 1));
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0)) else {
    panic!("first acquire must miss");
  };
  drop(reserve(&table, 1));

  assert_eq!(acquire_within(&table, 0), Outcome::Hit(block_id));
  assert_eq!(
    acquire_within(&table, 1),
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
}

#[test]
fn test_mapping_table_block_ids_skip_free_slots() {
  let table = MappingTable::new(1, 2);
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0)) else {
    panic!("first acquire must miss");
  };
  drop(reserve(&table, 1));

  assert_eq!(table.get_block_ids().collect::<Vec<_>>(), vec![block_id]);
}

#[test]
fn test_mapping_table_no_evictable_slot() {
  let table = MappingTable::new(1, 1);
  let _guard = reserve(&table, 0);

  assert!(table.try_acquire(TABLE, 1).is_none());
}

#[test]
fn test_mapping_table_rollback_slot_pinned_by_flusher() {
  let table = Arc::new(MappingTable::new(1, 1));
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0)) else {
    panic!("first acquire must miss");
  };
  drop(reserve(&table, 1));

  let pinned = table.try_pin(block_id).unwrap();
  let waiter = spawn_acquire(&table, 2);
  assert!(is_waiting(&waiter));
  drop(pinned);

  assert_eq!(
    finished(&waiter),
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
}

#[test]
fn test_mapping_table_waiter_hits_installed_key_after_commit() {
  let table = Arc::new(MappingTable::new(1, 1));
  let guard = reserve(&table, 0);
  let block_id = guard.get_block_id();

  let waiter = spawn_acquire(&table, 0);
  assert!(is_waiting(&waiter));
  drop(guard.commit());

  assert_eq!(finished(&waiter), Outcome::Hit(block_id));
}

#[test]
fn test_mapping_table_waiter_installs_key_after_rollback() {
  let table = Arc::new(MappingTable::new(1, 1));
  let guard = reserve(&table, 0);
  let block_id = guard.get_block_id();

  let waiter = spawn_acquire(&table, 0);
  assert!(is_waiting(&waiter));
  drop(guard);

  assert_eq!(
    finished(&waiter),
    Outcome::Evicted {
      block_id,
      evicted: false
    }
  );
}

#[test]
fn test_mapping_table_waiters_of_one_key_share_one_install() {
  let table = Arc::new(MappingTable::new(1, 1));
  let guard = reserve(&table, 0);
  let block_id = guard.get_block_id();

  let waiters: Vec<_> = (0..3).map(|_| spawn_acquire(&table, 1)).collect();
  assert!(waiters.iter().all(is_waiting));
  drop(guard.commit());

  let outcomes: Vec<_> = waiters.iter().map(finished).collect();
  let installed = Outcome::Evicted {
    block_id,
    evicted: true,
  };
  assert!(outcomes.contains(&installed));
  assert_eq!(
    outcomes
      .iter()
      .filter(|&outcome| *outcome == Outcome::Hit(block_id))
      .count(),
    2
  );
}
