use std::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use crate::utils::SlotPool;

pub struct Select<S> {
  tasks: SlotPool<S>,
  keys: Vec<u64>,
}
impl<S> Select<S> {
  #[cfg(all(test, not(loom)))]
  pub fn new() -> Self {
    Self::with_capacity(4)
  }
  pub fn with_capacity(capacity: usize) -> Self {
    Self {
      tasks: SlotPool::with_capacity(capacity),
      keys: Vec::new(),
    }
  }
  pub fn push(&mut self, selectable: S) {
    let key = self.tasks.insert(selectable);
    self.keys.push(key);
  }
  pub const fn len(&self) -> usize {
    self.tasks.len()
  }
  pub const fn is_empty(&self) -> bool {
    self.tasks.is_empty()
  }
}
impl<S: Future> Select<S> {
  pub async fn select(&mut self) -> Option<S::Output> {
    if self.is_empty() {
      return None;
    }
    let (i, v) = SelectFuture::new(self).await;
    self.tasks.discard(self.keys.swap_remove(i));
    Some(v)
  }
}

struct SelectFuture<'a, S> {
  select: &'a mut Select<S>,
}
impl<'a, S> SelectFuture<'a, S> {
  const fn new(select: &'a mut Select<S>) -> Self {
    Self { select }
  }
}

impl<'a, S: Future> Future for SelectFuture<'a, S> {
  type Output = (usize, S::Output);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    for (i, k) in this.select.keys.iter().copied().enumerate() {
      let Some(task) = this.select.tasks.get_mut(k) else {
        unreachable!()
      };
      if let Poll::Ready(v) = unsafe { Pin::new_unchecked(task).poll(cx) } {
        return Poll::Ready((i, v));
      };
    }

    Poll::Pending
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/select.rs"]
mod tests;
