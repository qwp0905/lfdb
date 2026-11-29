use std::{
  iter::repeat_with,
  sync::Arc,
  thread::{current, Builder},
};

use crossbeam_deque::{Injector, Steal, Stealer, Worker};
use crossbeam_utils::Backoff;

use super::{
  create_task_with, AsyncTask, SharedFn, TaskFulfiller, ThreadParker, ThreadSlot,
  UnwindSpawner,
};

enum Context {
  Task(TaskFulfiller<()>),
  Term,
}

const fn worker_loop(
  local: Worker<Context>,
  core: Arc<Core<Context>>,
  id: usize,
) -> impl FnOnce() {
  move || {
    let backoff = Backoff::new();
    loop {
      while !backoff.is_completed() {
        let Some(ctx) = core.pop_or_steal(&local, id) else {
          backoff.snooze();
          continue;
        };

        match ctx {
          Context::Task(fulfiller) => fulfiller.fulfill(()),
          Context::Term => return core.drain_task(&local),
        }
        backoff.reset();
      }

      backoff.reset();
      let Some(ctx) = core.parker.park_or_cancel(|| core.pop_or_steal(&local, id)) else {
        continue;
      };

      // enqueued but tasks are left. state will be changed by producer.
      match ctx {
        Context::Task(fulfiller) => fulfiller.fulfill(()),
        Context::Term => return core.drain_task(&local),
      }
    }
  }
}

struct Core<A> {
  global: Injector<A>,
  stealers: Box<[Stealer<A>]>,
  parker: ThreadParker,
}
impl<A> Core<A> {
  fn new(count: usize) -> (Self, Vec<Worker<A>>) {
    let mut workers = Vec::with_capacity(count);
    let mut stealers = Vec::with_capacity(count);

    for _ in 0..count {
      let worker = Worker::new_fifo();
      stealers.push(worker.stealer());
      workers.push(worker);
    }

    (
      Self {
        global: Injector::new(),
        stealers: stealers.into_boxed_slice(),
        parker: ThreadParker::new(),
      },
      workers,
    )
  }

  fn drain_task(&self, local: &Worker<A>) {
    while let Some(ctx) = local.pop() {
      self.global.push(ctx);
    }
    self.parker.wake_all();
  }

  fn steal_from_other(&self, id: usize) -> Steal<A> {
    (0..self.stealers.len())
      .filter(move |&i| i != id)
      .map(|i| self.stealers[i].steal())
      .collect()
  }

  fn steal_one(&self, local: &Worker<A>, id: usize) -> Steal<A> {
    self
      .global
      .steal_batch_and_pop(local)
      .or_else(|| self.steal_from_other(id))
  }

  /*
   * Standard work-stealing priority:
   * 1. run local work first,
   * 2. pull a batch from the global injector,
   * 3. steal from other workers as a fallback.
   */
  fn pop_or_steal<'a>(&self, local: &Worker<A>, id: usize) -> Option<A>
  where
    A: 'a,
  {
    if let Some(task) = local.pop() {
      return Some(task);
    }
    repeat_with(|| self.steal_one(local, id))
      .find(|steal| !steal.is_retry())
      .and_then(|steal| steal.success())
  }

  fn push_global(&self, value: A) {
    self.global.push(value);
  }
  fn pop_global(&self) -> Option<A> {
    repeat_with(|| self.global.steal())
      .find(|steal| !steal.is_retry())
      .and_then(|steal| steal.success())
  }
}

pub struct ThreadPool {
  core: Arc<Core<Context>>,
  threads: Box<[ThreadSlot]>,
}
impl ThreadPool {
  pub fn new<S: ToString>(name: S, size: usize, count: usize) -> Self {
    let (core, workers) = Core::new(count);
    let core = Arc::new(core);
    let mut threads = Vec::with_capacity(count);
    let name = name.to_string();
    for (id, local) in workers.into_iter().enumerate() {
      let thread = Builder::new()
        .name(name.clone())
        .stack_size(size)
        .spawn_unwind(worker_loop(local, core.clone(), id));
      threads.push(ThreadSlot::new(thread));
    }
    Self {
      core,
      threads: threads.into_boxed_slice(),
    }
  }

  fn spawn_internal<F, T>(core: &Core<Context>, f: F) -> AsyncTask<T>
  where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
  {
    let (task, pending) = create_task_with(|_| f());
    core.push_global(Context::Task(task));
    core.parker.wake_once();
    pending
  }

  pub fn spawn<F, T>(&self, f: F) -> AsyncTask<T>
  where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
  {
    Self::spawn_internal(&self.core, f)
  }

  pub fn fork<T, R, F, I>(&self, input: I, handler: F) -> ForkJoin<R>
  where
    I: ExactSizeIterator<Item = T>,
    T: Send + 'static,
    R: Send + 'static,
    F: Fn(T) -> R + Send + Sync + 'static,
  {
    let count = input.len();
    let mut pending = Vec::with_capacity(count);
    let handler = SharedFn::new(handler);
    for value in input {
      let handler = handler.clone();
      let (r, p) = create_task_with(move |_| handler.call(value));
      self.core.push_global(Context::Task(r));
      pending.push(p);
    }

    for _ in 0..self.threads.len().min(count) {
      self.core.parker.wake_once();
    }

    ForkJoin::new(pending)
  }

  fn typed_executor<T, R, F>(&self, handler: F) -> TypedExecutor<T, R>
  where
    F: Fn(T) -> R + Send + Sync + 'static,
  {
    TypedExecutor::new(self.core.clone(), SharedFn::new(handler))
  }

  pub fn stream<T, R, F>(&self, handler: F) -> ForkStream<T, R>
  where
    F: Fn(T) -> R + Send + Sync + 'static,
  {
    ForkStream::new(self.typed_executor(handler))
  }

  pub fn close(&self) {
    let threads = self
      .threads
      .iter()
      .filter_map(|th| th.close())
      .collect::<Vec<_>>();
    if threads.is_empty() {
      return;
    }

    for _ in 0..threads.len() {
      self.core.push_global(Context::Term);
    }

    self.core.parker.wake_all();
    for handle in threads {
      debug_assert_ne!(
        handle.thread().id(),
        current().id(),
        "a worker must not close its own pool"
      );
      handle.join().unwrap();
    }

    while let Some(ctx) = self.core.pop_global() {
      if let Context::Task(task) = ctx {
        task.fulfill(());
      }
    }
  }
}

struct TypedExecutor<T, R> {
  core: Arc<Core<Context>>,
  handler: SharedFn<'static, T, R>,
}
impl<T, R> TypedExecutor<T, R> {
  const fn new(core: Arc<Core<Context>>, handler: SharedFn<'static, T, R>) -> Self {
    Self { core, handler }
  }
  fn execute(&self, input: T) -> AsyncTask<R>
  where
    T: Send + 'static,
    R: Send + 'static,
  {
    let handler = self.handler.clone();
    ThreadPool::spawn_internal(&self.core, move || handler.call(input))
  }
}

pub struct ForkStream<T, R> {
  executor: TypedExecutor<T, R>,
  inner: ForkJoin<R>,
}
impl<T, R> ForkStream<T, R> {
  const fn new(executor: TypedExecutor<T, R>) -> Self {
    Self {
      executor,
      inner: ForkJoin::new(Vec::new()),
    }
  }

  pub fn push(&mut self, input: T)
  where
    T: Send + 'static,
    R: Send + 'static,
  {
    let pending = self.executor.execute(input);
    self.inner.push(pending);
  }

  pub fn join(self) -> impl Iterator<Item = R> {
    self.inner.join()
  }

  pub fn drain_all(&mut self) -> impl Iterator<Item = R> + '_ {
    self.inner.drain()
  }
}

pub struct ForkJoin<T> {
  pending: Vec<AsyncTask<T>>,
}
impl<T> ForkJoin<T> {
  const fn new(pending: Vec<AsyncTask<T>>) -> Self {
    Self { pending }
  }

  fn push(&mut self, pending: AsyncTask<T>) {
    self.pending.push(pending);
  }

  pub fn join(self) -> impl Iterator<Item = T> {
    self.pending.into_iter().map(|recv| recv.wait().unwrap())
  }

  fn drain(&mut self) -> impl Iterator<Item = T> + '_ {
    self.pending.drain(..).map(|recv| recv.wait().unwrap())
  }
}
impl Drop for ThreadPool {
  fn drop(&mut self) {
    self.close();
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/pool.rs"]
mod tests;
