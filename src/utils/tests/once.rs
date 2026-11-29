use std::cell::Cell;

use super::*;

struct Tracked<'a> {
  id: usize,
  drops: &'a [Cell<usize>],
}
impl<'a> Tracked<'a> {
  const fn new(id: usize, drops: &'a [Cell<usize>]) -> Self {
    Self { id, drops }
  }
}
impl Drop for Tracked<'_> {
  fn drop(&mut self) {
    let count = &self.drops[self.id];
    count.set(count.get() + 1);
  }
}

fn counters(len: usize) -> Vec<Cell<usize>> {
  (0..len).map(|_| Cell::new(0)).collect()
}

#[test]
fn test_empty_cell_has_no_value() {
  let cell = OnceBox::<usize>::new();
  assert_eq!(cell.get(), None);
}

#[test]
fn test_first_set_is_kept() {
  let cell = OnceBox::new();
  assert_eq!(cell.set(1), Ok(()));
  assert_eq!(cell.get(), Some(&1));
}

#[test]
fn test_later_set_returns_kept_value() {
  let cell = OnceBox::new();
  assert_eq!(cell.set(1), Ok(()));
  assert_eq!(cell.set(2), Err(&1));
  assert_eq!(cell.get(), Some(&1));
}

#[test]
fn test_get_or_init_initializes_empty_cell() {
  let calls = Cell::new(0);
  let cell = OnceBox::new();
  let value = cell.get_or_init(|| {
    calls.set(calls.get() + 1);
    1
  });
  assert_eq!(*value, 1);
  assert_eq!(calls.get(), 1);
  assert_eq!(cell.get(), Some(&1));
}

#[test]
fn test_get_or_init_skips_init_when_set() {
  let cell = OnceBox::new();
  assert_eq!(cell.set(1), Ok(()));
  assert_eq!(*cell.get_or_init(|| unreachable!()), 1);
}

#[test]
fn test_values_are_dropped_once() {
  let drops = counters(2);
  let cell = OnceBox::new();
  assert!(cell.set(Tracked::new(0, &drops)).is_ok());

  let kept = cell.set(Tracked::new(1, &drops)).err().unwrap();
  assert_eq!(kept.id, 0);
  assert_eq!(drops[0].get(), 0);
  assert_eq!(drops[1].get(), 1);

  drop(cell);
  assert_eq!(drops[0].get(), 1);
  assert_eq!(drops[1].get(), 1);

  let drops = counters(1);
  drop(OnceBox::<Tracked>::new());
  assert_eq!(drops[0].get(), 0);
}
