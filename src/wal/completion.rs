use std::{
  cell::{Cell, UnsafeCell},
  collections::BTreeSet,
  io,
  sync::atomic::{fence, AtomicU64, Ordering},
};

use crossbeam_queue::SegQueue;
use crossbeam_skiplist::SkipSet;
use crossbeam_utils::Backoff;

use super::{
  AppendOrder, AtomicWriteSeq, FsyncResult, LogRecord, SegmentGeneration, WriteSeq,
  WAL_BLOCK_SIZE,
};
use crate::{
  background::{AsyncTask, ThreadParker},
  disk::{AtomicDiskPointer, Pointer},
  utils::{AtomicBitmap, AtomicSizedBitmap, BatchQueue, OnceBox},
};

const MAX_RECORD: usize = WAL_BLOCK_SIZE.div_ceil(LogRecord::MIN_BYTES);
const CAP: usize = AtomicSizedBitmap::<MAX_RECORD>::calc_capacity();

pub struct AppendCompletion {
  frontier: Cell<AppendOrder>,
  completed: AtomicSizedBitmap<CAP>,
}
impl AppendCompletion {
  pub const fn new(frontier: AppendOrder) -> Self {
    Self {
      frontier: Cell::new(frontier),
      completed: AtomicSizedBitmap::new(),
    }
  }
  pub fn wait_until(&self, threshold: AppendOrder) {
    let backoff = Backoff::new();
    loop {
      let ready = self.frontier.get();
      if ready >= threshold {
        return;
      }
      if !self.completed.contains(ready as u64) {
        backoff.snooze();
        continue;
      }
      self.frontier.set(ready + 1);
    }
  }

  pub fn complete(&self, order: AppendOrder) {
    self.completed.insert(order as u64);
  }
}

enum WriteCompletionTrial {
  Err(io::ErrorKind),
  Completed,
  Advance(Pointer, AsyncTask<io::Result<()>>),
}

/**
 * A failed write is never marked completed, so the frontier cannot step over it.
 * Waiters do not know where their records landed, so once the completed prefix is
 * broken every later wait must fail.
 */
pub struct WriteCompletion {
  queue: SegQueue<(Pointer, AsyncTask<io::Result<()>>)>,
  frontier: AtomicDiskPointer,
  completed: AtomicBitmap,
  error: OnceBox<io::ErrorKind>,
  parker: ThreadParker,
}
impl WriteCompletion {
  pub fn new(capacity: usize) -> Self {
    Self {
      queue: SegQueue::new(),
      frontier: AtomicDiskPointer::new(0),
      completed: AtomicBitmap::new(capacity),
      error: OnceBox::new(),
      parker: ThreadParker::new(),
    }
  }

  pub fn error(&self) -> Option<io::ErrorKind> {
    self.error.get().copied()
  }

  fn completed_from(&self, current: Pointer) -> impl Iterator<Item = Pointer> + '_ {
    (current..).take_while(|&i| self.completed.contains(i))
  }

  fn try_advance(&self, current: Pointer) {
    let Some(i) = self.completed_from(current).last() else {
      return;
    };
    if self.frontier.fetch_max(i + 1, Ordering::Release) <= i {
      self.parker.wake_all();
    };
  }

  fn try_wait(&self, threshold: Pointer) -> Option<WriteCompletionTrial> {
    if let Some(&kind) = self.error.get() {
      return Some(WriteCompletionTrial::Err(kind));
    }
    let current = self.frontier.load(Ordering::Acquire);
    if threshold <= current {
      return Some(WriteCompletionTrial::Completed);
    }
    if let Some((ptr, batched)) = self.queue.pop() {
      return Some(WriteCompletionTrial::Advance(ptr, batched));
    }
    self.try_advance(current);
    None
  }

  async fn handle_trial(&self, trial: WriteCompletionTrial) -> Option<io::Result<()>> {
    match trial {
      WriteCompletionTrial::Err(kind) => Some(Err(kind.into())),
      WriteCompletionTrial::Completed => Some(Ok(())),
      WriteCompletionTrial::Advance(ptr, batched) => {
        if let Err(err) = batched.await {
          let _ = self.error.set(err.kind());
          self.parker.wake_all();
          return Some(Err(err));
        }
        self.completed.insert(ptr);
        fence(Ordering::SeqCst);
        self.try_advance(self.frontier.load(Ordering::Acquire));
        None
      }
    }
  }

  pub async fn wait_until(&self, threshold: Pointer) -> io::Result<()> {
    if let Some(trial) = self.try_wait(threshold) {
      if let Some(result) = self.handle_trial(trial).await {
        return result;
      }
    }

    loop {
      let Some(trial) = self.parker.poll_with(|| self.try_wait(threshold)).await else {
        continue;
      };
      if let Some(result) = self.handle_trial(trial).await {
        return result;
      }
    }
  }

  pub fn register(&self, ptr: Pointer, batch: AsyncTask<io::Result<()>>) {
    self.queue.push((ptr, batch));
    self.parker.wake_once();
  }
}

enum SyncCompletionTrial {
  Err(io::ErrorKind),
  Completed,
  Advance(SegmentGeneration, FsyncResult),
}

/**
 * Like `WriteCompletion`, a failure is kept instead of advancing the frontier, and
 * it covers every later generation because the prefix across segments is broken.
 */
pub struct SyncCompletion {
  queue: SegQueue<(SegmentGeneration, FsyncResult)>,
  frontier: AtomicU64,
  completed: SkipSet<SegmentGeneration>,
  error: OnceBox<io::ErrorKind>,
  parker: ThreadParker,
}
impl SyncCompletion {
  pub fn new() -> Self {
    Self {
      queue: SegQueue::new(),
      frontier: AtomicU64::new(0),
      completed: SkipSet::new(),
      error: OnceBox::new(),
      parker: ThreadParker::new(),
    }
  }

  pub fn register(&self, generation: SegmentGeneration, fsync: FsyncResult) {
    self.queue.push((generation, fsync));
    self.parker.wake_once();
  }

  pub fn failover(&self, kind: io::ErrorKind) {
    let _ = self.error.set(kind);
    self.parker.wake_all();
  }

  fn try_wait(&self, generation: SegmentGeneration) -> Option<SyncCompletionTrial> {
    if let Some(&kind) = self.error.get() {
      return Some(SyncCompletionTrial::Err(kind));
    }
    let current = self.frontier.load(Ordering::Acquire);
    if generation <= current {
      return Some(SyncCompletionTrial::Completed);
    }
    if let Some((gen, pending)) = self.queue.pop() {
      return Some(SyncCompletionTrial::Advance(gen, pending));
    }
    self.try_advance(current);
    None
  }

  async fn handle_trial(&self, trial: SyncCompletionTrial) -> Option<io::Result<()>> {
    match trial {
      SyncCompletionTrial::Err(kind) => Some(Err(kind.into())),
      SyncCompletionTrial::Completed => Some(Ok(())),
      SyncCompletionTrial::Advance(gen, pending) => {
        if let Err(err) = pending.await {
          self.failover(err.kind());
          return Some(Err(err));
        }
        self.completed.insert(gen);
        fence(Ordering::SeqCst);
        self.try_advance(self.frontier.load(Ordering::Acquire));
        None
      }
    }
  }

  /**
   * Wait until enough rotated segment fsync has completed.
   *
   * `generation` is used as a count-based durability barrier, not as an identity
   * lookup for a particular fsync result. When this returns successfully, at least
   * that many queued segment sync operations have completed.
   */
  pub async fn wait_until(&self, generation: SegmentGeneration) -> io::Result<()> {
    if let Some(trial) = self.try_wait(generation) {
      if let Some(result) = self.handle_trial(trial).await {
        return result;
      }
    }

    loop {
      let Some(trial) = self.parker.poll_with(|| self.try_wait(generation)).await else {
        continue;
      };
      if let Some(result) = self.handle_trial(trial).await {
        return result;
      }
    }
  }

  fn try_advance(&self, current: SegmentGeneration) {
    let Some(entry) = (current..).map_while(|i| self.completed.remove(&i)).last() else {
      return;
    };
    let frontier = entry.value() + 1;
    if self.frontier.fetch_max(frontier, Ordering::Release) < frontier {
      self.parker.wake_all();
    }
  }

  pub async fn drain(&self) {
    while let Some((gen, pending)) = self.queue.pop() {
      let _ = pending.await;
      self.completed.insert(gen);
      self.try_advance(self.frontier.load(Ordering::Acquire));
    }
  }
}

/**
 * Only the batch owner advances the frontier, so completions never race on it
 * and the completed set needs no synchronization of its own.
 */
pub struct LogCompletion {
  frontier: AtomicWriteSeq,
  batch: BatchQueue<WriteSeq>,
  completed: UnsafeCell<BTreeSet<WriteSeq>>,
}
impl LogCompletion {
  pub fn new(last_write_seq: WriteSeq) -> Self {
    Self {
      frontier: AtomicWriteSeq::new(last_write_seq),
      batch: BatchQueue::new(),
      completed: UnsafeCell::new(BTreeSet::new()),
    }
  }

  pub fn get_frontier(&self) -> WriteSeq {
    self.frontier.load(Ordering::Acquire)
  }

  pub fn complete(&self, write_seq: WriteSeq) {
    let Some(mut occupied) = self.batch.compete(write_seq) else {
      return;
    };

    loop {
      // Another owner may have advanced the frontier while ownership was released.
      let mut frontier = self.frontier.load(Ordering::Relaxed);
      let completed = unsafe { &mut *self.completed.get() };
      completed.extend(occupied.drain_all());

      let advanced = completed
        .iter()
        .zip(frontier..)
        .take_while(|&(&seq, expected)| seq == expected)
        .count();
      if advanced > 0 {
        frontier += advanced as WriteSeq;
        *completed = completed.split_off(&frontier);
        self.frontier.store(frontier, Ordering::Release);
      }

      let Some(next) = occupied.release() else {
        return;
      };
      occupied = next;
    }
  }
}
unsafe impl Sync for LogCompletion {}

#[cfg(all(test, not(loom)))]
#[path = "tests/completion.rs"]
mod tests;
