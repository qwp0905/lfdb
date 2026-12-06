use std::{mem::replace, ptr::null_mut};

enum Slot<T> {
  Occupied(T),
  Vacant(Option<usize>),
}

#[repr(align(2))]
struct Node<T> {
  slot: Slot<T>,
  next: *mut Node<T>,
  prev: *mut Node<T>,
}
impl<T> Node<T> {
  const fn vacant(next: Option<usize>) -> Self {
    Self {
      slot: Slot::Vacant(next),
      next: null_mut(),
      prev: null_mut(),
    }
  }

  const fn occupied(value: T) -> Self {
    Self {
      slot: Slot::Occupied(value),
      next: null_mut(),
      prev: null_mut(),
    }
  }
}

pub struct SlotPool<T> {
  slots: Box<[Node<T>]>,
  head: Option<usize>,
  len: usize,
  overflow: *mut Node<T>,
}
impl<T> SlotPool<T> {
  pub fn with_capacity(capacity: usize) -> Self {
    let capacity = capacity.max(1);
    let mut slots = Box::new_uninit_slice(capacity);
    for (i, slot) in slots.iter_mut().take(capacity - 1).enumerate() {
      slot.write(Node::vacant(Some(i + 1)));
    }
    slots[capacity - 1].write(Node::vacant(None));
    Self {
      slots: unsafe { slots.assume_init() },
      head: Some(0),
      len: 0,
      overflow: null_mut(),
    }
  }

  pub fn insert(&mut self, value: T) -> u64 {
    if let Some(index) = self.head {
      let Slot::Vacant(next) =
        replace(&mut self.slots[index].slot, Slot::Occupied(value))
      else {
        unreachable!("head points to an occupied slot");
      };
      self.head = next;
      self.len += 1;
      return (index << 1 | 1) as _;
    }

    let node = Box::into_raw(Box::new(Node::occupied(value)));
    if !self.overflow.is_null() {
      unsafe { (*self.overflow).prev = node };
      unsafe { (*node).next = self.overflow };
    };
    self.overflow = node;
    self.len += 1;
    node as _
  }
  pub fn get_mut(&mut self, key: u64) -> Option<&mut T> {
    if key & 1 != 0 {
      let index = key as usize >> 1;
      let Slot::Occupied(value) = &mut self.slots[index].slot else {
        return None;
      };
      return Some(value);
    };
    unsafe {
      let Slot::Occupied(value) = &mut (*(key as *mut Node<T>)).slot else {
        unreachable!("heap allocated node must be occupied.")
      };
      Some(value)
    }
  }

  #[cfg(any(target_os = "linux", all(test, not(loom))))]
  pub fn get(&self, key: u64) -> Option<&T> {
    if key & 1 != 0 {
      let index = key as usize >> 1;
      let Slot::Occupied(value) = &self.slots[index].slot else {
        return None;
      };
      return Some(value);
    };
    unsafe {
      let Slot::Occupied(value) = &(*(key as *mut Node<T>)).slot else {
        unreachable!("heap allocated node must be occupied.")
      };
      Some(value)
    }
  }

  #[cfg(any(target_os = "linux", all(test, not(loom))))]
  pub fn remove(&mut self, key: u64) -> Option<T> {
    if key & 1 != 0 {
      let index = key as usize >> 1;
      let Slot::Occupied(value) =
        replace(&mut self.slots[index].slot, Slot::Vacant(self.head))
      else {
        return None;
      };
      self.head = Some(index);
      self.len -= 1;
      return Some(value);
    }

    let node = unsafe { Box::from_raw(key as *mut Node<T>) };
    let prev = node.prev;
    let next = node.next;
    if !prev.is_null() {
      unsafe { (*prev).next = next };
    } else {
      self.overflow = next;
    };

    if !next.is_null() {
      unsafe { (*next).prev = prev };
    };

    self.len -= 1;
    let Slot::Occupied(value) = node.slot else {
      unreachable!("heap allocated node must be occupied.");
    };
    Some(value)
  }
  pub const fn len(&self) -> usize {
    self.len
  }
  pub const fn is_empty(&self) -> bool {
    self.len == 0
  }
  pub fn discard(&mut self, key: u64) {
    if key & 1 != 0 {
      let index = key as usize >> 1;
      self.slots[index].slot = Slot::Vacant(self.head);
      self.head = Some(index);
      self.len -= 1;
      return;
    }

    let ptr = key as *mut Node<T>;
    let node = unsafe { &mut *ptr };
    let prev = node.prev;
    let next = node.next;
    if !prev.is_null() {
      unsafe { (*prev).next = next };
    } else {
      self.overflow = next;
    };

    if !next.is_null() {
      unsafe { (*next).prev = prev };
    };
    self.len -= 1;
    drop(unsafe { Box::from_raw(ptr) });
  }
}

impl<T> Drop for SlotPool<T> {
  fn drop(&mut self) {
    let mut overflow = self.overflow;
    while !overflow.is_null() {
      overflow = unsafe { Box::from_raw(overflow) }.next;
    }
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/slot_pool.rs"]
mod tests;
