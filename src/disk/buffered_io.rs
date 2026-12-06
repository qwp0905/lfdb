use std::{io, path::PathBuf, sync::Arc};

use super::{DirHandle, IOBackend, IO_RETRY};
use crate::{
  error::Result,
  page::{AlignedBuf, ALIGN},
  utils::{create_static_mut, create_static_ref},
  Error,
};

/**
 * Buffered writer for direct-I/O append-style output.
 *
 * Callers append arbitrary byte slices, and the handle packs them into an
 * internally aligned buffer before issuing positioned writes. The mutable API
 * makes this a single-writer stream handle.
 */
pub struct AppendIOHandle {
  file: Box<dyn IOBackend>,
  buffer: Option<AlignedBuf>,
  buffer_offset: usize,
  file_offset: u64,
}
impl AppendIOHandle {
  pub fn new(file: Box<dyn IOBackend>) -> Self {
    Self {
      file,
      buffer: Some(AlignedBuf::new(ALIGN)),
      buffer_offset: 0,
      file_offset: 0,
    }
  }
  pub async fn append(&mut self, mut buf: &[u8]) -> Result {
    while !buf.is_empty() {
      debug_assert!(self.buffer_offset <= ALIGN);
      if self.buffer_offset == ALIGN {
        self.flush_buf().await?;
        self.file_offset += ALIGN as u64;
        self.buffer_offset = 0;
      }

      let end = (self.buffer_offset + buf.len()).min(ALIGN);
      let bytes = end - self.buffer_offset;
      self.buffer.as_mut().unwrap().as_mut_slice()[self.buffer_offset..end]
        .copy_from_slice(&buf[..bytes]);
      self.buffer_offset = end;
      buf = &buf[bytes..];
    }
    Ok(())
  }
  async fn flush_buf(&mut self) -> Result {
    for _ in 0..IO_RETRY {
      let buffer = self.buffer.take().unwrap();
      let len = buffer.len();
      // SAFETY: the callback owns `buffer` until the write completes.
      let static_ref = unsafe { create_static_ref::<[u8]>(buffer.as_slice()) };
      let (result, buffer) = self
        .file
        .pwrite_with(static_ref, self.file_offset, move |result| (result, buffer))
        .await;
      self.buffer = Some(buffer);
      if result.map_err(Error::IO)? == len {
        return Ok(());
      }
    }
    Err(Error::IO(io::Error::from(io::ErrorKind::WriteZero)))
  }
  /**
   * Flush the buffered stream, sync the file, and finish the writer.
   *
   * The handle is consumed because this is the finalization step for the append
   * stream.
   */
  pub async fn flush_all(&mut self) -> Result {
    self.flush_buf().await?;
    self.file.fsync().await.map_err(Error::IO)?;
    Ok(())
  }
}

/**
 * Buffered sequential reader for direct-I/O scan-style input.
 *
 * The handle reads through an internally aligned buffer and copies out exactly
 * the number of bytes requested by the caller. Like `AppendIOHandle`, it hides
 * the memory and disk alignment details from higher layers.
 */
pub struct ScanIOHandle {
  file: Box<dyn IOBackend>,
  buffer: Option<AlignedBuf>,
  buffer_offset: usize,
  file_offset: u64,
  base_dir: Arc<DirHandle>,
  filename: PathBuf,
}
impl ScanIOHandle {
  pub fn new(
    file: Box<dyn IOBackend>,
    base_dir: Arc<DirHandle>,
    filename: PathBuf,
  ) -> Self {
    Self {
      file,
      buffer: Some(AlignedBuf::new(ALIGN)),
      buffer_offset: ALIGN,
      file_offset: 0,
      base_dir,
      filename,
    }
  }
  async fn fill_buf(&mut self) -> Result {
    for _ in 0..IO_RETRY {
      let mut buffer = self.buffer.take().unwrap();
      let len = buffer.len();
      // SAFETY: the callback owns `buffer` until the read completes.
      let static_ref = unsafe { create_static_mut::<[u8]>(buffer.as_mut_slice()) };
      let (result, buffer) = self
        .file
        .pread_with(static_ref, self.file_offset, move |result| (result, buffer))
        .await;
      self.buffer = Some(buffer);
      if result.map_err(Error::IO)? == len {
        return Ok(());
      }
    }
    Err(Error::IO(io::Error::from(io::ErrorKind::UnexpectedEof)))
  }
  pub async fn read_to_vec(&mut self, bytes: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0; bytes];
    self.read(&mut buf).await?;
    Ok(buf)
  }
  pub async fn read_array<const N: usize>(&mut self) -> Result<[u8; N]> {
    let mut buf = [0; N];
    self.read(&mut buf).await?;
    Ok(buf)
  }
  async fn read(&mut self, mut buf: &mut [u8]) -> Result {
    while !buf.is_empty() {
      debug_assert!(self.buffer_offset <= ALIGN);
      if self.buffer_offset == ALIGN {
        self.fill_buf().await?;
        self.file_offset += ALIGN as u64;
        self.buffer_offset = 0;
      }

      let end = (self.buffer_offset + buf.len()).min(ALIGN);
      let bytes = end - self.buffer_offset;
      let slice = &self.buffer.as_ref().unwrap().as_slice()[self.buffer_offset..end];
      buf[..bytes].copy_from_slice(slice);
      self.buffer_offset = end;
      buf = &mut buf[bytes..];
    }
    Ok(())
  }
  pub async fn len(&self) -> Result<u64> {
    self.file.len().await.map_err(Error::IO)
  }
  pub async fn truncate(&self) -> Result {
    self
      .base_dir
      .remove(&self.filename)
      .await
      .map_err(Error::IO)
  }
  pub const fn get_offset(&self) -> u64 {
    self.file_offset + (self.buffer_offset as u64) - (ALIGN as u64)
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/buffered_io.rs"]
mod tests;
