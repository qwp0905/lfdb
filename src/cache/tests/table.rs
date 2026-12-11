use std::{sync::Arc, time::Duration};

use tokio::{task::JoinHandle, time::timeout};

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

fn spawn_acquire(table: &Arc<MappingTable>, pointer: Pointer) -> JoinHandle<Outcome> {
  let table = table.clone();
  tokio::spawn(async move { Outcome::commit(table.acquire(TABLE, pointer).await) })
}

/**
 * A lost wake leaves the acquire waiting forever, so the wait is bounded to
 * report a failure instead of hanging.
 */
async fn finished(waiter: JoinHandle<Outcome>) -> Outcome {
  timeout(TIMEOUT, waiter)
    .await
    .expect("acquire did not finish")
    .unwrap()
}

async fn is_waiting(waiter: &mut JoinHandle<Outcome>) -> bool {
  timeout(Duration::from_millis(100), waiter).await.is_err()
}

async fn acquire_within(table: &Arc<MappingTable>, pointer: Pointer) -> Outcome {
  finished(spawn_acquire(table, pointer)).await
}

async fn reserve(table: &MappingTable, pointer: Pointer) -> EvictionGuard<'_> {
  let Acquired::Evicted(guard) = table.acquire(TABLE, pointer).await else {
    panic!("pointer {pointer} is expected to miss");
  };
  guard
}

#[tokio::test]
async fn test_mapping_table_commit_then_hit() {
  let table = MappingTable::new(1, 1);
  let Outcome::Evicted { block_id, evicted } =
    Outcome::commit(table.acquire(TABLE, 0).await)
  else {
    panic!("first acquire must miss");
  };
  assert!(!evicted);

  assert_eq!(
    Outcome::commit(table.acquire(TABLE, 0).await),
    Outcome::Hit(block_id)
  );
}

#[tokio::test]
async fn test_mapping_table_rollback_fresh_slot() {
  let table = MappingTable::new(1, 1);
  let guard = reserve(&table, 0).await;
  assert!(!guard.is_evicted());
  let block_id = guard.get_block_id();
  drop(guard);

  let guard = reserve(&table, 0).await;
  assert_eq!(guard.get_block_id(), block_id);
  assert!(!guard.is_evicted());
}

#[tokio::test]
async fn test_mapping_table_rollback_evicted_slot() {
  let table = Arc::new(MappingTable::new(1, 1));
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0).await)
  else {
    panic!("first acquire must miss");
  };

  let guard = reserve(&table, 1).await;
  assert!(guard.is_evicted());
  drop(guard);

  assert_eq!(
    acquire_within(&table, 1).await,
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
  assert_eq!(
    acquire_within(&table, 0).await,
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
}

#[tokio::test]
async fn test_mapping_table_rollback_keeps_evicted_key_reachable() {
  let table = Arc::new(MappingTable::new(1, 1));
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0).await)
  else {
    panic!("first acquire must miss");
  };
  drop(reserve(&table, 1).await);

  assert_eq!(acquire_within(&table, 0).await, Outcome::Hit(block_id));
  assert_eq!(
    acquire_within(&table, 1).await,
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
}

#[tokio::test]
async fn test_mapping_table_block_ids_skip_free_slots() {
  let table = MappingTable::new(1, 2);
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0).await)
  else {
    panic!("first acquire must miss");
  };
  drop(reserve(&table, 1).await);

  assert_eq!(table.get_block_ids().collect::<Vec<_>>(), vec![block_id]);
}

#[tokio::test]
async fn test_mapping_table_no_evictable_slot() {
  let table = MappingTable::new(1, 1);
  let _guard = reserve(&table, 0).await;

  assert!(table.try_acquire(TABLE, 1).is_none());
}

#[tokio::test]
async fn test_mapping_table_rollback_slot_pinned_by_flusher() {
  let table = Arc::new(MappingTable::new(1, 1));
  let Outcome::Evicted { block_id, .. } = Outcome::commit(table.acquire(TABLE, 0).await)
  else {
    panic!("first acquire must miss");
  };
  drop(reserve(&table, 1).await);

  let pinned = table.try_pin(block_id).unwrap();
  let mut waiter = spawn_acquire(&table, 2);
  assert!(is_waiting(&mut waiter).await);
  drop(pinned);

  assert_eq!(
    finished(waiter).await,
    Outcome::Evicted {
      block_id,
      evicted: true
    }
  );
}

#[tokio::test]
async fn test_mapping_table_waiter_hits_installed_key_after_commit() {
  let table = Arc::new(MappingTable::new(1, 1));
  let guard = reserve(&table, 0).await;
  let block_id = guard.get_block_id();

  let mut waiter = spawn_acquire(&table, 0);
  assert!(is_waiting(&mut waiter).await);
  drop(guard.commit());

  assert_eq!(finished(waiter).await, Outcome::Hit(block_id));
}

#[tokio::test]
async fn test_mapping_table_waiter_installs_key_after_rollback() {
  let table = Arc::new(MappingTable::new(1, 1));
  let guard = reserve(&table, 0).await;
  let block_id = guard.get_block_id();

  let mut waiter = spawn_acquire(&table, 0);
  assert!(is_waiting(&mut waiter).await);
  drop(guard);

  assert_eq!(
    finished(waiter).await,
    Outcome::Evicted {
      block_id,
      evicted: false
    }
  );
}

#[tokio::test]
async fn test_mapping_table_waiters_of_one_key_share_one_install() {
  let table = Arc::new(MappingTable::new(1, 1));
  let guard = reserve(&table, 0).await;
  let block_id = guard.get_block_id();

  let mut waiters: Vec<_> = (0..3).map(|_| spawn_acquire(&table, 1)).collect();
  for waiter in &mut waiters {
    assert!(is_waiting(waiter).await);
  }
  drop(guard.commit());

  let mut outcomes = Vec::new();
  for waiter in waiters {
    outcomes.push(finished(waiter).await);
  }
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
