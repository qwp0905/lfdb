use std::{
  ffi::CString,
  fs::ReadDir,
  io::{IoSlice, Result},
  path::Path,
  sync::Arc,
};

use crate::background::{create_task, create_task_with, AsyncTask, TaskFulfiller};

use super::OpenFlags;

pub const IO_RETRY: u8 = 3;

pub enum IOTask {
  Pread {
    offset: u64,
    buf: &'static mut [u8],
    fulfiller: TaskFulfiller<Result<usize>>,
  },
  Pwrite {
    offset: u64,
    buf: &'static [u8],
    fulfiller: TaskFulfiller<Result<usize>>,
  },
  Pwritev {
    offset: u64,
    bufs: &'static [IoSlice<'static>],
    fulfiller: TaskFulfiller<Result<usize>>,
  },
  Fsync {
    fulfiller: TaskFulfiller<Result<()>>,
  },
  Fdatasync {
    fulfiller: TaskFulfiller<Result<()>>,
  },
  Fallocate {
    offset: u64,
    len: u64,
    fulfiller: TaskFulfiller<Result<()>>,
  },
  FileLen {
    fulfiller: TaskFulfiller<Result<u64>>,
  },
}

pub enum DiskTask {
  Open {
    path: CString,
    flags: OpenFlags,
    fulfiller: TaskFulfiller<Result<usize>>,
  },
  RemoveFile {
    path: CString,
    fulfiller: TaskFulfiller<Result<()>>,
  },
  Exists {
    path: CString,
    fulfiller: TaskFulfiller<Result<bool>>,
  },
  Rename {
    from: CString,
    to: CString,
    fulfiller: TaskFulfiller<Result<()>>,
  },
}

/**
 * Low-level operations for one opened filesystem object.
 *
 * This trait is modeled after the operation set available on a single Linux
 * file descriptor: positioned reads and writes, vectored writes, allocation,
 * durability calls, metadata access, and advisory locking. Other platform
 * backends provide the closest matching behavior, and test backends can use the
 * same interface to inject I/O faults.
 */
pub trait IOBackend: Send + Sync {
  fn submit(&self, task: IOTask);
  fn try_flock(&self) -> Result<bool>;
  fn unlock(&self) -> Result<()>;
}
impl dyn IOBackend {
  pub fn pread_with<T: Send + 'static, F: FnOnce(Result<usize>) -> T + Send + 'static>(
    &self,
    buf: &'static mut [u8],
    offset: u64,
    callback: F,
  ) -> AsyncTask<T> {
    let (fulfiller, done) = create_task_with(callback);
    let task = IOTask::Pread {
      offset,
      buf,
      fulfiller,
    };
    self.submit(task);
    done
  }

  pub fn pwrite_with<
    T: Send + 'static,
    F: FnOnce(Result<usize>) -> T + Send + 'static,
  >(
    &self,
    buf: &'static [u8],
    offset: u64,
    callback: F,
  ) -> AsyncTask<T> {
    let (fulfiller, done) = create_task_with(callback);
    let task = IOTask::Pwrite {
      offset,
      buf,
      fulfiller,
    };
    self.submit(task);
    done
  }
  pub fn pwrite(&self, buf: &'static [u8], offset: u64) -> AsyncTask<Result<usize>> {
    let (fulfiller, done) = create_task();
    let task = IOTask::Pwrite {
      offset,
      buf,
      fulfiller,
    };
    self.submit(task);
    done
  }
  pub fn pwritev_with<
    T: Send + 'static,
    F: FnOnce(Result<usize>) -> T + Send + 'static,
  >(
    &self,
    bufs: &'static [IoSlice<'static>],
    offset: u64,
    callback: F,
  ) -> AsyncTask<T> {
    let (fulfiller, done) = create_task_with(callback);
    let task = IOTask::Pwritev {
      offset,
      bufs,
      fulfiller,
    };
    self.submit(task);
    done
  }
  pub fn fsync_with<T: Send + 'static, F: FnOnce(Result<()>) -> T + Send + 'static>(
    &self,
    callback: F,
  ) -> AsyncTask<T> {
    let (fulfiller, done) = create_task_with(callback);
    let task = IOTask::Fsync { fulfiller };
    self.submit(task);
    done
  }
  pub fn fsync(&self) -> AsyncTask<Result<()>> {
    let (fulfiller, done) = create_task();
    let task = IOTask::Fsync { fulfiller };
    self.submit(task);
    done
  }
  pub fn fdatasync_with<
    T: Send + 'static,
    F: FnOnce(Result<()>) -> T + Send + 'static,
  >(
    &self,
    callback: F,
  ) -> AsyncTask<T> {
    let (fulfiller, done) = create_task_with(callback);
    let task = IOTask::Fdatasync { fulfiller };
    self.submit(task);
    done
  }
  pub fn fallocate(&self, offset: u64, len: u64) -> AsyncTask<Result<()>> {
    let (fulfiller, done) = create_task();
    let task = IOTask::Fallocate {
      offset,
      len,
      fulfiller,
    };
    self.submit(task);
    done
  }
  pub fn fallocate_with<
    T: Send + 'static,
    F: FnOnce(Result<()>) -> T + Send + 'static,
  >(
    &self,
    offset: u64,
    len: u64,
    callback: F,
  ) -> AsyncTask<T> {
    let (fulfiller, done) = create_task_with(callback);
    let task = IOTask::Fallocate {
      offset,
      len,
      fulfiller,
    };
    self.submit(task);
    done
  }
  pub fn len(&self) -> AsyncTask<Result<u64>> {
    let (fulfiller, done) = create_task();
    let task = IOTask::FileLen { fulfiller };
    self.submit(task);
    done
  }
}

/**
 * Low-level filesystem namespace backend and `IOBackend` factory.
 *
 * `IOBackend` abstracts operations on one opened handle. `DiskBackend` abstracts
 * the surrounding filesystem namespace: opening handles, listing directories,
 * creating directories, renaming paths, removing files, and checking path
 * existence. Like `IOBackend`, it follows the Linux filesystem model first and
 * lets other platforms provide the closest practical behavior.
 */
pub trait DiskBackend: Send + Sync {
  fn submit(&self, task: DiskTask);
  /**
   * # Safety
   * `raw` must come from an open task this backend received through `submit`,
   * and be adopted only once, since it carries ownership of the opened handle.
   */
  unsafe fn adopt(&self, raw: usize) -> Box<dyn IOBackend>;
  fn read_dir(&self, path: &Path) -> Result<ReadDir>;
  fn ensure_dir(&self, path: &Path) -> Result<()>;
  /**
   * Joins the I/O threads, so the owner must call it from outside them. Dropping
   * is not enough: an I/O callback can hold the last reference.
   */
  fn close(&self);
}

impl dyn DiskBackend {
  pub fn open(
    self: &Arc<Self>,
    flags: OpenFlags,
    path: &Path,
  ) -> AsyncTask<Result<Box<dyn IOBackend>>> {
    let this = self.clone();
    // SAFETY: the task is submitted to this backend right below, and its callback runs once.
    let callback = move |result: Result<_>| unsafe { result.map(|raw| this.adopt(raw)) };

    let path = CString::new(path.as_os_str().as_encoded_bytes())
      .expect("path must not contains nul string.");
    let (fulfiller, done) = create_task_with(callback);
    let task = DiskTask::Open {
      path,
      flags,
      fulfiller,
    };
    self.submit(task);
    done
  }
  pub fn open_with<T, F>(
    self: &Arc<Self>,
    flags: OpenFlags,
    path: &Path,
    callback: F,
  ) -> AsyncTask<T>
  where
    T: Send + 'static,
    F: FnOnce(Result<Box<dyn IOBackend>>) -> T + Send + 'static,
  {
    let this = self.clone();
    // SAFETY: the task is submitted to this backend right below, and its callback runs once.
    let callback =
      move |result: Result<_>| callback(unsafe { result.map(|raw| this.adopt(raw)) });

    let path = CString::new(path.as_os_str().as_encoded_bytes())
      .expect("path must not contains nul string.");
    let (fulfiller, done) = create_task_with(callback);
    let task = DiskTask::Open {
      path,
      flags,
      fulfiller,
    };
    self.submit(task);
    done
  }

  pub fn remove_file(&self, path: &Path) -> AsyncTask<Result<()>> {
    let (fulfiller, done) = create_task();
    let path = CString::new(path.as_os_str().as_encoded_bytes())
      .expect("path must not contains nul string.");
    let task = DiskTask::RemoveFile { path, fulfiller };
    self.submit(task);
    done
  }
  pub fn exists(&self, path: &Path) -> AsyncTask<Result<bool>> {
    let (fulfiller, done) = create_task();
    let path = CString::new(path.as_os_str().as_encoded_bytes())
      .expect("path must not contains nul string.");
    let task = DiskTask::Exists { path, fulfiller };
    self.submit(task);
    done
  }
  pub fn rename(&self, from: &Path, to: &Path) -> AsyncTask<Result<()>> {
    let (fulfiller, done) = create_task();
    let from = CString::new(from.as_os_str().as_encoded_bytes())
      .expect("path must not contains nul string.");
    let to = CString::new(to.as_os_str().as_encoded_bytes())
      .expect("path must not contains nul string.");
    let task = DiskTask::Rename {
      from,
      to,
      fulfiller,
    };
    self.submit(task);
    done
  }
}
