use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::Backoff;

use super::{BlobLen, BlobMetadata, BlobOffset, BLOB_SIZE, BLOB_THRESHOLD};
use crate::{
  disk::{IOHandle, PendingIO},
  page::AlignedBuf,
  utils::{create_static_mut, create_static_ref, just_drop},
  Error, Result,
};

/**
 * Handle for one fixed-size blob segment.
 *
 * A blob segment is preallocated when opened, writes its blob id into the file
 * header, and then hands out byte ranges by advancing an atomic reservation
 * offset. Since space is allocated up front, blob writes use the write-only IO
 * path rather than the dynamic alloc-and-write path.
 */
pub struct BlobHandle {
  io: IOHandle,
  metadata: BlobMetadata,
  reserved: AtomicU64,
}
impl BlobHandle {
  pub const fn new(io: IOHandle, metadata: BlobMetadata) -> Self {
    Self {
      io,
      metadata,
      reserved: AtomicU64::new(0),
    }
  }
  pub const fn metadata(&self) -> &BlobMetadata {
    &self.metadata
  }
  pub fn reserve(&self, size: BlobOffset) -> BlobReserved {
    let mut offset = self.reserved.load(Ordering::Relaxed);
    let backoff = Backoff::new();
    loop {
      let new = offset + size;
      if new > BLOB_SIZE {
        return BlobReserved::Eof;
      }
      let Err(c) = self.reserved.compare_exchange_weak(
        offset,
        new,
        Ordering::Relaxed,
        Ordering::Relaxed,
      ) else {
        if new > BLOB_THRESHOLD {
          return BlobReserved::Last(offset);
        }
        return BlobReserved::Ok(offset);
      };

      offset = c;
      backoff.spin()
    }
  }

  /**
   * Read a blob range into an aligned owned buffer.
   *
   * Blob IO uses `AlignedBuf` as its value buffer type because reads and writes go
   * through the direct-IO-oriented path.
   */
  pub async fn read_at(&self, offset: BlobOffset, len: BlobLen) -> Result<AlignedBuf> {
    let mut buf = AlignedBuf::new(len as usize);
    let static_ref = unsafe { create_static_mut::<[u8]>(buf.get_mut_aligned_slice()) };
    let (result, buf) = self
      .io
      .read_with(static_ref, offset, move |result| (result, buf))
      .await;
    result.map(|_| buf).map_err(Error::IO)
  }

  pub async fn write(&self, data: AlignedBuf, offset: BlobOffset) -> Result {
    // Blob segments are preallocated fixed-size files, so blob writes use the
    // write-only path. Submit the aligned physical slice required by direct IO.
    //
    // SAFETY: the callback owns `data` until the write completes, so the slice stays
    // valid for as long as the IO worker reads it.
    let static_ref = unsafe { create_static_ref::<[u8]>(data.get_aligned_slice()) };
    self
      .io
      .write_with(static_ref, offset, just_drop(data))
      .await
      .map_err(Error::IO)
  }
  pub fn sync(&self) -> PendingIO {
    self.io.fdatasync()
  }
  pub async fn truncate(&self) -> Result {
    self.io.truncate().await.map_err(Error::IO)
  }
}

pub enum BlobReserved {
  /**
   * Reservation succeeded and this segment can continue accepting reservations.
   */
  Ok(BlobOffset),
  /**
   * Reservation succeeded, but this segment reached its writable threshold.
   * The handle reports that no more reservations should be placed here.
   */
  Last(BlobOffset),
  /**
   * Reservation failed because the segment has no room for the requested range.
   */
  Eof,
}
