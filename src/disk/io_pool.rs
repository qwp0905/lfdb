use std::{
  cell::UnsafeCell,
  convert::identity,
  fs::DirEntry,
  future::{ready, Future, Ready},
  io,
  path::{Path, PathBuf},
  pin::Pin,
  sync::Arc,
  task::{Context, Poll},
  thread::sleep,
  time::Duration,
};

use super::{
  AppendIOHandle, DirHandle, DiskBackend, IOScheduler, OpenFlags, ScanIOHandle,
};
use crate::{
  background::AsyncTask,
  disk::IO_RETRY,
  metrics::MetricsRegistry,
  utils::{error, just_drop, AsyncMutex},
  Error, Result,
};

const RETRY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_RETRY: u8 = 10;

pub enum PendingIO<T: 'static = io::Result<()>> {
  Fulfilled(Ready<T>),
  Scheduled(AsyncTask<T>),
}
impl<T> PendingIO<T> {
  fn fulfilled(v: T) -> Self {
    Self::Fulfilled(ready(v))
  }
}

impl<T> Future for PendingIO<T> {
  type Output = T;
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    match self.get_mut() {
      Self::Fulfilled(ready) => Pin::new(ready).poll(cx),
      Self::Scheduled(task) => Pin::new(task).poll(cx),
    }
  }
}

/**
 * Engine-local filesystem facade.
 *
 * `IOPool` owns the database base directory lock, keeps the shared IO worker
 * pool, exposes namespace operations, and creates the file handles used by the
 * storage layers. In practice this is the central entry point for disk access
 * inside the engine, not just a handle factory.
 */
pub struct IOPool {
  metrics: Arc<MetricsRegistry>,
  base_dir: Arc<DirHandle>,
}
impl IOPool {
  pub async fn with_backend<T: DiskBackend + 'static>(
    backend: T,
    base_path: &Path,
    metrics: Arc<MetricsRegistry>,
  ) -> Result<Self> {
    // The base directory lock prevents multiple engine processes from using the
    // same database directory. Retry is a courtesy delay, not a recovery protocol:
    // if another process keeps the lock, opening the pool fails.
    let base_dir = DirHandle::ensure(base_path, Arc::new(backend), metrics.clone())
      .await
      .map_err(Error::IO)
      .map(Arc::new)?;
    for _ in 0..MAX_RETRY {
      if base_dir.try_lock().map_err(Error::IO)? {
        return Ok(Self { metrics, base_dir });
      }

      error!(
        "dir {:?} are still in use. trying to retry in {} secs...",
        base_dir.get_path(),
        RETRY_INTERVAL.as_secs(),
      );
      sleep(RETRY_INTERVAL);
    }
    Err(Error::DirOpenFailed)
  }

  pub async fn open_append_io(&self, filename: &Path) -> Result<AppendIOHandle> {
    let backend = self
      .base_dir
      .open(OpenFlags::write_only(), filename)
      .await
      .map_err(Error::IO)?;
    Ok(AppendIOHandle::new(backend))
  }
  pub async fn open_scan_io(&self, filename: &Path) -> Result<ScanIOHandle> {
    let backend = self
      .base_dir
      .open(OpenFlags::read_only(), filename)
      .await
      .map_err(Error::IO)?;
    Ok(ScanIOHandle::new(
      backend,
      self.base_dir.clone(),
      filename.to_path_buf(),
    ))
  }

  fn open_full_with<T, F>(&self, filename: &Path, callback: F) -> AsyncTask<T>
  where
    T: Send + 'static,
    F: FnOnce(io::Result<IOHandle>) -> T + Send + 'static,
  {
    // Direct IO bypasses the OS page cache for predictable latency.
    // To compensate for the lack of OS write buffering, writes are
    // accumulated and sorted in the IO scheduler, then flushed as a
    // single pwritev call per contiguous range.
    let flags = OpenFlags::full();
    let metrics = self.metrics.clone();
    let base_dir = self.base_dir.clone();
    let name = AsyncMutex::new(filename.to_path_buf());
    self.base_dir.open_with(flags, filename, |result| {
      let result = result.map(|backend| IOHandle {
        scheduler: IOScheduler::new(Arc::from(backend)),
        metrics,
        base_dir,
        filename: name,
      });
      callback(result)
    })
  }

  fn open_full(&self, filename: &Path) -> AsyncTask<io::Result<IOHandle>> {
    self.open_full_with(filename, identity)
  }

  pub async fn open_dynamic_sized(&self, filename: &Path) -> Result<IOHandle> {
    let mut handle = self.open_full(filename).await.map_err(Error::IO)?;
    let len = handle.scheduler.backend().len().await.map_err(Error::IO)?;
    handle.scheduler.set_alloc(len);
    Ok(handle)
  }

  pub fn open_static_sized_with<T, F>(&self, filename: &Path, callback: F) -> AsyncTask<T>
  where
    T: Send + 'static,
    F: FnOnce(io::Result<IOHandle>) -> T + Send + 'static,
  {
    self.open_full_with(filename, callback)
  }
  pub fn open_static_sized(&self, filename: &Path) -> AsyncTask<io::Result<IOHandle>> {
    self.open_full(filename)
  }

  pub fn close(&self) {
    self.base_dir.close();
  }

  /**
   * Durably sync base-directory namespace changes.
   *
   * Call this after operations that must make directory entries durable, such as
   * creating, removing, or renaming files. The method is exposed as a low-level
   * primitive so the caller decides which namespace changes require a durability
   * boundary.
   */
  pub async fn sync_dir(&self) -> Result {
    self.base_dir.fdatasync().await.map_err(Error::IO)
  }
  pub fn read_dir(&self) -> Result<Vec<DirEntry>> {
    self.base_dir.read().map_err(Error::IO)
  }
  pub async fn truncate(&self, filename: &Path) -> Result<()> {
    self.base_dir.remove(filename).await.map_err(Error::IO)
  }
  pub async fn exists(&self, filename: &Path) -> Result<bool> {
    self.base_dir.exists(filename).await.map_err(Error::IO)
  }
}
/*
 * No I/O callback holds the pool itself, so this never runs on an I/O thread and
 * can always join them.
 */
impl Drop for IOPool {
  fn drop(&mut self) {
    self.close();
    let _ = self.base_dir.unlock();
  }
}

/**
 * Main handle for one opened file backend.
 *
 * `IOHandle` owns an `IOBackend` and exposes the engine's general file access
 * operations for it: positioned reads, batched asynchronous writes, data sync,
 * full sync, preallocation, rename, truncate, and filename tracking. It is the
 * broadest file-handle abstraction in the disk layer.
 */
pub struct IOHandle {
  scheduler: IOScheduler,
  metrics: Arc<MetricsRegistry>,
  base_dir: Arc<DirHandle>,
  filename: AsyncMutex<PathBuf>,
}
impl IOHandle {
  pub async fn read_with<T, F>(
    &self,
    buf: &'static mut [u8],
    offset: u64,
    callback: F,
  ) -> T
  where
    T: Send + 'static,
    F: FnOnce(io::Result<()>) -> T + Send + 'static,
  {
    let Some(pin) = self.scheduler.try_pin_owned() else {
      return callback(Ok(()));
    };
    let len = buf.len();
    let start = self.metrics.disk_read.start();
    let metrics = self.metrics.clone();
    let mut callback = move |result: io::Result<()>| {
      drop(pin);
      metrics.disk_read.record(start);
      callback(result)
    };

    let buf = UnsafeCell::from_mut(buf);
    for _ in 0..IO_RETRY {
      let result = self
        .scheduler
        .backend()
        .pread_with(
          unsafe { &mut *buf.get() },
          offset,
          move |result| match result {
            Ok(n) if n < len => Err(callback),
            Ok(_) => Ok(callback(Ok(()))),
            Err(err) => Ok(callback(Err(err))),
          },
        )
        .await;
      match result {
        Ok(v) => return v,
        Err(err) => callback = err,
      }
    }
    callback(Err(io::Error::from(io::ErrorKind::UnexpectedEof)))
  }

  pub fn sync_dir(&self) -> PendingIO {
    self.base_dir.fdatasync()
  }

  pub fn write_with<R, F>(
    &self,
    buf: &'static [u8],
    offset: u64,
    callback: F,
  ) -> PendingIO<R>
  where
    R: Send + 'static,
    F: FnOnce(io::Result<()>) -> R + Send + 'static,
  {
    let Some(pin) = self.scheduler.try_pin_owned() else {
      return PendingIO::fulfilled(callback(Ok(())));
    };
    let done =
      self
        .scheduler
        .publish_write_with(buf, offset, pin, &self.metrics, callback);
    PendingIO::Scheduled(done)
  }

  pub fn fdatasync(&self) -> PendingIO {
    let Some(pin) = self.scheduler.try_pin_owned() else {
      return PendingIO::fulfilled(Ok(()));
    };
    let done = self.scheduler.publish_sync(pin, &self.metrics);
    PendingIO::Scheduled(done)
  }

  pub fn fsync(&self) -> PendingIO {
    let Some(pin) = self.scheduler.try_pin_owned() else {
      return PendingIO::fulfilled(Ok(()));
    };
    let done = self.scheduler.backend().fsync_with(just_drop(pin));
    PendingIO::Scheduled(done)
  }

  pub fn fallocate(&self, offset: u64, len: u64) -> PendingIO {
    let Some(pin) = self.scheduler.try_pin_owned() else {
      return PendingIO::fulfilled(Ok(()));
    };
    let done = self
      .scheduler
      .backend()
      .fallocate_with(offset, len, just_drop(pin));
    PendingIO::Scheduled(done)
  }

  pub fn fallocate_then<T, F>(self, offset: u64, len: u64, callback: F) -> PendingIO<T>
  where
    T: Send + 'static,
    F: FnOnce(io::Result<()>, Self) -> T + Send + 'static,
  {
    let Some(pin) = self.scheduler.try_pin_owned() else {
      return PendingIO::fulfilled(callback(Ok(()), self));
    };
    let backend = self.scheduler.backend().clone();
    let callback = move |result: io::Result<()>| {
      drop(pin);
      callback(result, self)
    };
    let done = backend.fallocate_with(offset, len, callback);
    PendingIO::Scheduled(done)
  }

  /**
   * Remove the file represented by this handle.
   *
   * Requests keep the backend pinned until they complete, so closing first waits
   * out the operations already in flight and rejects any later ones before the
   * file is removed.
   */
  pub async fn truncate(&self) -> io::Result<()> {
    self.scheduler.close().await;
    let name = self.filename.lock().await;
    self.base_dir.remove(&name).await
  }

  pub async fn rename(&self, new_filename: PathBuf) -> io::Result<()> {
    let mut filename = self.filename.lock().await;
    self.base_dir.rename(&filename, &new_filename).await?;
    *filename = new_filename;
    Ok(())
  }
}
