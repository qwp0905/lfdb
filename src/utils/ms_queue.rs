use std::{ops::Deref, ptr::NonNull, sync::atomic::Ordering};

use crossbeam_epoch::{pin, unprotected, Atomic, Guard, Owned, Shared};

use super::loom::{fence, AtomicBool, UnsafeCell};

struct Node<T> {
  data: UnsafeCell<Option<T>>,
  next: Atomic<Node<T>>,
  released: AtomicBool,
}
impl<T> Node<T> {
  fn new(value: T) -> Self {
    Self {
      data: UnsafeCell::new(Some(value)),
      next: Atomic::null(),
      released: AtomicBool::new(false),
    }
  }
  fn dummy() -> Self {
    Self {
      data: UnsafeCell::new(None),
      next: Atomic::null(),
      released: AtomicBool::new(true),
    }
  }

  unsafe fn get_data(&self) -> &T {
    self.data.with(|v| unsafe { (*v).as_ref().unwrap() })
  }

  #[cfg(test)]
  unsafe fn take_data(&self) -> T {
    self.data.with_mut(|v| unsafe { (*v).take().unwrap() })
  }
}

unsafe fn drop_node<T>(node: *const Node<T>) {
  if !unsafe { (*node).released.fetch_or(true, Ordering::Release) } {
    return;
  }
  fence(Ordering::Acquire);
  let _ = unsafe { Shared::from(node).into_owned() };
}

pub struct MsQueue<T> {
  head: Atomic<Node<T>>,
  tail: Atomic<Node<T>>,
}
impl<T> MsQueue<T> {
  pub fn new() -> Self {
    Self {
      head: Atomic::null(),
      tail: Atomic::null(),
    }
  }

  /**
   * Head is set before tail, and nodes are linked only through tail, so a null
   * head means no node has been linked yet.
   */
  fn ensure_init<'g>(
    &self,
    value: T,
    guard: &'g Guard,
  ) -> (Shared<'g, Node<T>>, Owned<Node<T>>) {
    let tail = self.tail.load(Ordering::Acquire, guard);
    if !tail.is_null() {
      return (tail, Owned::new(Node::new(value)));
    }

    let mut spare = None;
    let mut head = self.head.load(Ordering::Acquire, guard);
    if head.is_null() {
      match self.head.compare_exchange(
        Shared::null(),
        Owned::new(Node::dummy()),
        Ordering::Release,
        Ordering::Acquire,
        guard,
      ) {
        Ok(installed) => head = installed,
        Err(err) => {
          head = err.current;
          spare = Some(err.new);
        }
      }
    }

    let tail = match self.tail.compare_exchange(
      Shared::null(),
      head,
      Ordering::Release,
      Ordering::Acquire,
      guard,
    ) {
      Ok(_) => head,
      Err(err) => err.current,
    };
    let node = match spare {
      Some(mut spare) => {
        *spare = Node::new(value);
        spare
      }
      None => Owned::new(Node::new(value)),
    };
    (tail, node)
  }

  #[cfg(test)]
  pub fn push(&self, value: T) {
    unsafe { self.push_ref(value) };
  }

  pub unsafe fn push_ref(&self, value: T) -> PushGuard<T> {
    let guard = pin();
    let (mut tail, mut new) = self.ensure_init(value, &guard);

    loop {
      let tail_ref = unsafe { tail.deref() };
      let next = tail_ref.next.load(Ordering::Acquire, &guard);
      if !next.is_null() {
        match self.tail.compare_exchange_weak(
          tail,
          next,
          Ordering::Release,
          Ordering::Acquire,
          &guard,
        ) {
          Ok(_) => tail = next,
          Err(err) => tail = err.current,
        }
        continue;
      }

      match tail_ref.next.compare_exchange_weak(
        Shared::null(),
        new,
        Ordering::Release,
        Ordering::Relaxed,
        &guard,
      ) {
        Ok(new) => {
          let _ = self.tail.compare_exchange_weak(
            tail,
            new,
            Ordering::Release,
            Ordering::Relaxed,
            &guard,
          );
          return PushGuard::new(unsafe { &*new.as_raw() });
        }
        Err(err) => new = err.new,
      }
    }
  }

  pub fn pop_until(&self, mut predicate: impl FnMut(&T) -> bool) -> bool {
    let guard = pin();
    while let Some(node) = self.pop_node(&guard) {
      if predicate(unsafe { node.get_data() }) {
        return true;
      }
    }
    false
  }

  fn pop_node<'g>(&self, guard: &'g Guard) -> Option<&'g Node<T>> {
    let mut head = self.head.load(Ordering::Acquire, guard);
    if head.is_null() {
      return None;
    }
    loop {
      let next = unsafe { head.deref() }.next.load(Ordering::Acquire, guard);
      if next.is_null() {
        return None;
      }

      let tail = self.tail.load(Ordering::Relaxed, guard);
      if tail == head {
        let _ = self.tail.compare_exchange(
          tail,
          next,
          Ordering::Release,
          Ordering::Relaxed,
          guard,
        );
      }
      if let Err(err) = self.head.compare_exchange_weak(
        head,
        next,
        Ordering::Release,
        Ordering::Acquire,
        guard,
      ) {
        head = err.current;
        continue;
      }

      let head = head.as_raw();
      unsafe { guard.defer_unchecked(move || drop_node(head)) };
      return Some(unsafe { &*next.as_raw() });
    }
  }

  #[cfg(test)]
  pub fn pop(&self) -> Option<T> {
    let guard = pin();
    let node = self.pop_node(&guard)?;
    Some(unsafe { node.take_data() })
  }
}
impl<T> Drop for MsQueue<T> {
  fn drop(&mut self) {
    let guard = unsafe { unprotected() };
    let mut node = self.head.swap(Shared::null(), Ordering::Relaxed, guard);
    while let Some(node_ref) = unsafe { node.as_ref() } {
      let next = node_ref.next.load(Ordering::Relaxed, guard);
      let ptr = node.as_raw();
      unsafe { guard.defer_unchecked(move || drop_node(ptr)) };
      node = next;
    }
  }
}
impl<T> Default for MsQueue<T> {
  fn default() -> Self {
    Self::new()
  }
}

pub struct PushGuard<T> {
  node: NonNull<Node<T>>,
}
impl<T> PushGuard<T> {
  const fn new(node: &Node<T>) -> Self {
    Self {
      node: NonNull::from_ref(node),
    }
  }
}
impl<T> Drop for PushGuard<T> {
  fn drop(&mut self) {
    unsafe { drop_node(self.node.as_ptr()) };
  }
}

impl<T> Deref for PushGuard<T> {
  type Target = T;
  fn deref(&self) -> &Self::Target {
    unsafe { self.node.as_ref().get_data() }
  }
}
unsafe impl<T: Send> Send for PushGuard<T> {}

unsafe impl<T: Send> Send for MsQueue<T> {}
unsafe impl<T: Send + Sync> Sync for MsQueue<T> {}

#[cfg(all(test, not(loom)))]
#[path = "tests/ms_queue.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/ms_queue_loom.rs"]
mod tests;
