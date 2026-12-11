use std::sync::Arc;

use crate::{disk::IOPool, metrics::MetricsRegistry, DefaultDiskBackend};

use super::*;
use tempfile::TempDir;

#[tokio::test]
async fn test_scan_io() {
  let dir = TempDir::new_in(".").expect("dir failed.");
  let metrics = Arc::new(MetricsRegistry::new());
  let io_pool =
    IOPool::with_backend(DefaultDiskBackend::new().unwrap(), dir.path(), metrics)
      .await
      .unwrap();
  let filename = PathBuf::from("temp");

  let count = 10u8;
  const SIZE: usize = 384;
  let mut vectors = Vec::with_capacity(count as usize);
  for i in 0..count {
    let buf = [i; SIZE];
    vectors.push(buf);
  }

  {
    let mut handle = io_pool.open_append_io(&filename).await.unwrap();
    for buf in vectors.iter() {
      handle.append(buf).await.unwrap();
    }
    handle.flush_all().await.unwrap();
  }

  {
    let mut handle = io_pool.open_scan_io(&filename).await.unwrap();
    let mut offset = 0;
    for buf in vectors.iter() {
      assert_eq!(handle.get_offset(), offset);
      offset += buf.len() as u64;
      assert_eq!(*buf, handle.read_array::<SIZE>().await.unwrap());
    }

    let past_end = handle.read_array::<SIZE>().await;
    assert!(matches!(
      past_end,
      Err(Error::IO(err)) if err.kind() == io::ErrorKind::UnexpectedEof
    ));
  }
}
