use std::path::Path;

use super::*;
use crate::{disk::OpenFlags, utils::create_static_mut};
use tempfile::tempdir_in;

fn disk() -> Arc<dyn DiskBackend> {
  Arc::new(DefaultDiskBackend::new().unwrap())
}

async fn open(disk: &Arc<dyn DiskBackend>, path: &Path) -> Box<dyn IOBackend> {
  disk.open(OpenFlags::buffered(), path).await.unwrap()
}

async fn pread(
  file: &(dyn IOBackend + 'static),
  len: usize,
  offset: u64,
) -> Result<Vec<u8>> {
  let mut buf = vec![0; len];
  let static_ref = unsafe { create_static_mut::<[u8]>(buf.as_mut_slice()) };
  file
    .pread_with(static_ref, offset, move |result| {
      result.map(|read| {
        buf.truncate(read);
        buf
      })
    })
    .await
}

#[tokio::test]
async fn test_pread() -> Result<()> {
  let dir = tempdir_in(".")?;
  let disk = disk();
  let file = open(&disk, &dir.path().join("test_file.txt")).await;
  let content = b"Hello, World!";

  file.pwrite(content, 0).await?;
  file.fsync().await?;

  let buf = pread(&*file, 5, 0).await?;
  assert_eq!(buf.len(), 5);
  assert_eq!(&buf, b"Hello");

  let buf = pread(&*file, 5, 7).await?;
  assert_eq!(buf.len(), 5);
  assert_eq!(&buf, b"World");

  let buf = pread(&*file, 5, 20).await?;
  assert_eq!(buf.len(), 0);

  let buf = pread(&*file, 0, 0).await?;
  assert_eq!(buf.len(), 0);

  Ok(())
}

#[tokio::test]
async fn test_pwrite() {
  let dir = tempdir_in(".").unwrap();
  let disk = disk();
  let file = open(&disk, &dir.path().join("test_pwrite.txt")).await;

  let content = b"Hello";
  let bytes_written = file.pwrite(content, 0).await.unwrap();
  assert_eq!(bytes_written, 5);

  let content = b"World";
  let bytes_written = file.pwrite(content, 6).await.unwrap();
  assert_eq!(bytes_written, 5);

  let content = pread(&*file, 11, 0).await.unwrap();
  assert_eq!(
    unsafe { str::from_utf8_unchecked(&content) },
    "Hello\0World"
  );

  let empty_buf: &[u8] = &[];
  let bytes_written = file.pwrite(empty_buf, 0).await.unwrap();
  assert_eq!(bytes_written, 0);
}

#[tokio::test]
async fn test_allocate() -> Result<()> {
  let dir = tempdir_in(".")?;
  let disk = disk();
  let file = open(&disk, &dir.path().join("fallocate.txt")).await;

  assert!(file.fallocate(0, 0).await.is_err());

  file.fallocate(0, 100).await?;
  assert_eq!(file.len().await?, 100);

  file.fallocate(100, 200).await?;
  assert_eq!(file.len().await?, 300);

  file.fallocate(500, 10).await?;
  assert_eq!(file.len().await?, 510);

  assert!(file.fallocate(510, 0).await.is_err());

  Ok(())
}
