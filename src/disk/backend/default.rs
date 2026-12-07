use std::{
  fs::{create_dir_all, read_dir, File, TryLockError},
  io::Result,
  path::Path,
  sync::Arc,
};

use super::{from_raw, AsyncIO, BoundIOTask, DiskBackend, DiskTask, IOBackend, IOTask};

/**
 * The default `IOBackend` implementation is just `std::fs::File`.
 */
pub struct DefaultIOBackend {
  file: Arc<File>,
  async_io: Arc<AsyncIO>,
}
impl DefaultIOBackend {
  const fn new(file: Arc<File>, async_io: Arc<AsyncIO>) -> Self {
    Self { file, async_io }
  }
}
impl IOBackend for DefaultIOBackend {
  fn submit(&self, task: IOTask) {
    let task = match task {
      IOTask::Pread {
        offset,
        buf,
        fulfiller,
      } => BoundIOTask::Pread {
        offset,
        buf,
        file: self.file.clone(),
        fulfiller,
      },
      IOTask::Pwrite {
        offset,
        buf,
        fulfiller,
      } => BoundIOTask::Pwrite {
        offset,
        buf,
        file: self.file.clone(),
        fulfiller,
      },
      IOTask::Pwritev {
        offset,
        bufs,
        fulfiller,
      } => BoundIOTask::Pwritev {
        offset,
        bufs,
        file: self.file.clone(),
        fulfiller,
      },
      IOTask::Fsync { fulfiller } => BoundIOTask::Fsync {
        file: self.file.clone(),
        fulfiller,
      },
      IOTask::Fdatasync { fulfiller } => BoundIOTask::Fdatasync {
        file: self.file.clone(),
        fulfiller,
      },
      IOTask::Fallocate {
        offset,
        len,
        fulfiller,
      } => BoundIOTask::Fallocate {
        offset,
        len,
        file: self.file.clone(),
        fulfiller,
      },
      IOTask::FileLen { fulfiller } => BoundIOTask::FileLen {
        file: self.file.clone(),
        fulfiller,
        #[cfg(target_os = "linux")]
        statx: Box::new_uninit(),
      },
    };
    self.async_io.submit(task);
  }

  fn try_flock(&self) -> Result<bool> {
    match self.file.try_lock() {
      Ok(_) => Ok(true),
      Err(TryLockError::WouldBlock) => Ok(false),
      Err(TryLockError::Error(err)) => Err(err),
    }
  }
  fn unlock(&self) -> Result<()> {
    self.file.unlock()
  }
}

/**
 * Filesystem namespace operations implemented with the standard library.
 */
pub struct DefaultDiskBackend {
  async_io: Arc<AsyncIO>,
}
impl DefaultDiskBackend {
  pub fn new() -> Result<Self> {
    let async_io = AsyncIO::new(512)?;
    Ok(Self {
      async_io: Arc::new(async_io),
    })
  }
}
impl DiskBackend for DefaultDiskBackend {
  fn submit(&self, task: DiskTask) {
    let task = match task {
      DiskTask::Open {
        path,
        flags,
        fulfiller,
      } => BoundIOTask::Open {
        path,
        flags,
        fulfiller,
      },
      DiskTask::RemoveFile { path, fulfiller } => {
        BoundIOTask::RemoveFile { path, fulfiller }
      }
      DiskTask::Exists { path, fulfiller } => BoundIOTask::Exists {
        path,
        fulfiller,
        #[cfg(target_os = "linux")]
        statx: Box::new_uninit(),
      },
      DiskTask::Rename {
        from,
        to,
        fulfiller,
      } => BoundIOTask::Rename {
        from,
        to,
        fulfiller,
      },
    };
    self.async_io.submit(task);
  }
  unsafe fn adopt(&self, raw: usize) -> Box<dyn IOBackend> {
    let file = Arc::new(from_raw(raw));
    Box::new(DefaultIOBackend::new(file, self.async_io.clone()))
  }
  fn read_dir(&self, path: &Path) -> Result<std::fs::ReadDir> {
    read_dir(path)
  }

  fn ensure_dir(&self, path: &Path) -> Result<()> {
    create_dir_all(path)
  }

  fn close(&self) {
    self.async_io.close();
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/default.rs"]
mod tests;
