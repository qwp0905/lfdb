use loom::{
  cell::UnsafeCell,
  sync::{atomic::AtomicUsize, Arc},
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
    self.drops.fetch_add(1, Ordering::Relaxed);
  }
}
unsafe impl Sync for Payload {}

#[test]
fn racing_sets_keep_one_value() {
  loom::model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let cell = Arc::new(OnceBox::new());
    let handle = {
      let cell = cell.clone();
      let drops = drops.clone();
      thread::spawn(move || cell.set(Payload::new(1, &drops)).err().map(Payload::read))
    };

    let main = cell.set(Payload::new(2, &drops)).err().map(Payload::read);
    let other = handle.join().unwrap();
    let kept = cell.get().unwrap().read();

    assert_eq!(main.is_none(), kept == 2);
    assert_eq!(other.is_none(), kept == 1);
    assert!(main.into_iter().chain(other).all(|seen| seen == kept));

    drop(cell);
    assert_eq!(drops.load(Ordering::Relaxed), 2);
  });
}

#[test]
fn set_value_is_visible_to_reader() {
  loom::model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let cell = Arc::new(OnceBox::new());
    let reader = {
      let cell = cell.clone();
      thread::spawn(move || cell.get().map(Payload::read))
    };

    assert!(cell.set(Payload::new(1, &drops)).is_ok());
    let seen = reader.join().unwrap();
    assert!(seen.is_none_or(|value| value == 1));
  });
}
