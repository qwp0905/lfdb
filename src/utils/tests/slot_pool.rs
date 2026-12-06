use std::{ptr, rc::Rc};

use super::*;

const CAPACITY: usize = 4;
const TOTAL: usize = CAPACITY * 4;

/**
 * Completions arrive in any order, so each policy is checked while taking the
 * oldest, the newest, and the middle of the live values.
 */
const ORDERS: [fn(usize) -> usize; 3] = [|_| 0, |len| len - 1, |len| len / 2];

#[test]
fn test_slot_pool_return_value_of_each_key() {
  for pick in ORDERS {
    let mut pool = SlotPool::with_capacity(CAPACITY);
    let mut live: Vec<_> = (0..TOTAL).map(|v| (pool.insert(v), v)).collect();

    let mut inserted = TOTAL;
    while !live.is_empty() {
      let (key, value) = live.remove(pick(live.len()));
      assert_eq!(pool.remove(key), Some(value));

      if inserted < TOTAL * 2 {
        live.push((pool.insert(inserted), inserted));
        inserted += 1;
      }
      assert_eq!(pool.len(), live.len());
      for (key, value) in &live {
        assert_eq!(pool.get(*key), Some(value));
      }
    }
    assert!(pool.is_empty());
  }
}

#[test]
fn test_slot_pool_drop_remaining_values_once() {
  for pick in ORDERS {
    let value = Rc::new(());
    let mut pool = SlotPool::with_capacity(CAPACITY);
    let mut keys: Vec<_> = (0..TOTAL).map(|_| pool.insert(value.clone())).collect();

    for _ in 0..TOTAL / 2 {
      let key = keys.remove(pick(keys.len()));
      assert!(pool.remove(key).is_some());
    }
    assert_eq!(Rc::strong_count(&value), 1 + keys.len());

    drop(pool);
    assert_eq!(Rc::strong_count(&value), 1);
  }
}

#[test]
fn test_slot_pool_discard_drops_in_place() {
  for pick in ORDERS {
    let value = Rc::new(());
    let mut pool = SlotPool::with_capacity(CAPACITY);
    let mut live: Vec<_> = (0..TOTAL)
      .map(|v| (pool.insert((v, value.clone())), v))
      .collect();

    let mut inserted = TOTAL;
    while !live.is_empty() {
      let (key, _) = live.remove(pick(live.len()));
      pool.discard(key);
      assert_eq!(Rc::strong_count(&value), 1 + live.len());

      if inserted < TOTAL * 2 {
        live.push((pool.insert((inserted, value.clone())), inserted));
        inserted += 1;
      }
      assert_eq!(pool.len(), live.len());
      for (key, v) in &live {
        assert_eq!(pool.get(*key).map(|(v, _)| *v), Some(*v));
      }
    }
    assert!(pool.is_empty());
    assert_eq!(Rc::strong_count(&value), 1);
  }
}

#[test]
fn test_slot_pool_keeps_value_address() {
  for pick in ORDERS {
    let mut pool = SlotPool::with_capacity(CAPACITY);
    let mut live = Vec::new();
    for v in 0..TOTAL {
      let key = pool.insert(v);
      live.push((key, pool.get(key).unwrap() as *const usize));
    }

    let mut inserted = TOTAL;
    while !live.is_empty() {
      let (key, address) = live.remove(pick(live.len()));
      let value = pool.get_mut(key).unwrap();
      assert!(ptr::eq(value, address));
      *value = usize::MAX;
      assert_eq!(pool.get(key), Some(&usize::MAX));
      pool.discard(key);

      if inserted < TOTAL * 2 {
        let key = pool.insert(inserted);
        live.push((key, pool.get(key).unwrap() as *const usize));
        inserted += 1;
      }
      for (key, address) in &live {
        assert!(ptr::eq(pool.get(*key).unwrap(), *address));
      }
    }
  }
}
