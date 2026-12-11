use std::ffi::{CString, OsStr};
use std::fs::{exists, remove_file, rename};
use std::path::Path;
use std::sync::Arc;
use std::thread::{current, Builder};
use std::{io::Result, num::NonZero, thread::available_parallelism};

use crossbeam_queue::SegQueue;
use crossbeam_utils::Backoff;

use crate::background::{
  RegisterState, ThreadParker, ThreadSlot, ThreadWaker, UnwindSpawner,
};

use super::super::{fallocate, into_raw, pread, pwrite, pwritev, BoundIOTask};

fn to_path(path: &CString) -> &Path {
  Path::new(unsafe { OsStr::from_encoded_bytes_unchecked(path.to_bytes()) })
}

fn handle_task(task: BoundIOTask) {
  match task {
    BoundIOTask::Pread {
      offset,
      buf,
      file,
      fulfiller,
    } => fulfiller.fulfill(pread(&file, buf, offset)),
    BoundIOTask::Pwrite {
      offset,
      buf,
      fulfiller,
      file,
    } => fulfiller.fulfill(pwrite(&file, buf, offset)),
    BoundIOTask::Pwritev {
      offset,
      bufs,
      fulfiller,
      file,
    } => fulfiller.fulfill(pwritev(&file, bufs, offset)),
    BoundIOTask::Fsync { file, fulfiller } => fulfiller.fulfill(file.sync_all()),
    BoundIOTask::Fdatasync { file, fulfiller } => fulfiller.fulfill(file.sync_data()),
    BoundIOTask::Fallocate {
      offset,
      len,
      file,
      fulfiller,
    } => fulfiller.fulfill(fallocate(&file, offset, len)),
    BoundIOTask::FileLen { file, fulfiller } => {
      fulfiller.fulfill(file.metadata().map(|metadata| metadata.len()))
    }
    // SAFETY: the bytes come from `into_encoded_bytes` on this platform, unchanged
    // except for the trailing nul that `to_bytes` leaves out.
    BoundIOTask::Open {
      path,
      flags,
      fulfiller,
    } => fulfiller.fulfill(flags.open(to_path(&path)).map(into_raw)),
    BoundIOTask::RemoveFile { path, fulfiller } => {
      fulfiller.fulfill(remove_file(to_path(&path)))
    }
    BoundIOTask::Exists { path, fulfiller } => fulfiller.fulfill(exists(to_path(&path))),
    BoundIOTask::Rename {
      from,
      to,
      fulfiller,
    } => fulfiller.fulfill(rename(to_path(&from), to_path(&to))),
  };
}
pub struct AsyncIO {
  inner: Arc<Inner<BoundIOTask>>,
  slots: Box<[ThreadSlot]>,
}
impl AsyncIO {
  pub fn new(_: u32) -> Result<Self> {
    let count = available_parallelism().map(NonZero::get).unwrap_or(1);
    let mut slots = Box::new_uninit_slice(count);
    let inner = Arc::new(Inner::new());
    let handler = Arc::new(handle_task);
    for i in 0..count {
      let handle = Builder::new()
        .name("async io".to_string())
        .stack_size(64 << 10)
        .spawn_unwind(Inner::worker_loop(inner.clone(), handler.clone()));
      slots[i].write(ThreadSlot::new(handle));
    }
    Ok(Self {
      inner,
      slots: unsafe { slots.assume_init() },
    })
  }

  pub fn submit(&self, task: BoundIOTask) {
    self.inner.queue.push(Context::Dispatch(task));
    self.inner.parker.wake_once();
  }

  pub fn close(&self) {
    let threads = self
      .slots
      .iter()
      .filter_map(|slot| slot.close())
      .collect::<Vec<_>>();
    for _ in 0..threads.len() {
      self.inner.queue.push(Context::Term);
    }
    self.inner.parker.wake_all();
    for handle in threads {
      debug_assert_ne!(
        handle.thread().id(),
        current().id(),
        "a worker must not close its own pool"
      );
      handle.join().unwrap();
    }
  }
}
impl Drop for AsyncIO {
  fn drop(&mut self) {
    self.close();
  }
}

enum Context<T> {
  Dispatch(T),
  Term,
}

struct Inner<T> {
  queue: SegQueue<Context<T>>,
  parker: ThreadParker,
}
impl<T> Inner<T> {
  fn new() -> Self {
    Self {
      queue: SegQueue::new(),
      parker: ThreadParker::new(),
    }
  }

  const fn worker_loop(
    this: Arc<Self>,
    handler: Arc<dyn Fn(T) + Send + Sync>,
  ) -> impl FnOnce() + Send
  where
    T: Send,
  {
    move || {
      let waker = ThreadWaker::init();
      let backoff = Backoff::new();
      loop {
        while !backoff.is_completed() {
          let Some(ctx) = this.queue.pop() else {
            backoff.snooze();
            continue;
          };
          match ctx {
            Context::Dispatch(v) => handler(v),
            Context::Term => return,
          }
          backoff.reset();
        }

        match this.parker.register(|| this.queue.pop(), waker.clone()) {
          RegisterState::Canceled(Context::Dispatch(v)) => handler(v),
          RegisterState::Canceled(Context::Term) => return,
          RegisterState::Woken => {}
          RegisterState::Registered(guard) => {
            ThreadWaker::park();
            guard.disarm();
          }
        };
        backoff.reset();
      }
    }
  }
}
