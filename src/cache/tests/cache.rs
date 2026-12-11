use std::{sync::Arc, time::Duration};

use tempfile::{tempdir_in, TempDir};

use super::*;
use crate::{
  background::{block_on, EventBus},
  disk::{DefaultDiskBackend, IOPool},
  error::Error,
  page::PageMut,
  table::TableMapper,
  wal::{DurabilityGuard, WALConfig, RESERVED_TX},
};

const ORIGINAL: [u8; 8] = [1; 8];
const CHANGED: [u8; 8] = [2; 8];

async fn append<'a>(
  wal: &'a WriteAheadLog,
  table: &TableHandleRef,
  pointer: Pointer,
  page: PageMut<'_, PAGE_SIZE>,
) -> Result<DurabilityGuard<'a>> {
  wal
    .append_insert(
      RESERVED_TX,
      table.get_id(),
      pointer,
      RESERVED_TX,
      page.range(0..ORIGINAL.len()),
    )
    .await
}

struct Fixture {
  _dir: TempDir,
  cache: BlockCache,
  wal: Arc<WriteAheadLog>,
  table: TableHandleRef,
  pointer: Pointer,
  closed: bool,
}
impl Fixture {
  async fn new() -> Result<Self> {
    let dir = tempdir_in(".").map_err(Error::IO)?;
    let metrics = Arc::new(MetricsRegistry::new());
    let io_pool = Arc::new(
      IOPool::with_backend(
        DefaultDiskBackend::new().map_err(Error::IO)?,
        dir.path(),
        metrics.clone(),
      )
      .await?,
    );
    let wal = Arc::new(
      WriteAheadLog::init(
        WALConfig {
          max_file_size: 1 << 20,
          max_buffer_size: WALConfig::MIN_BUFFER_SIZE,
          segment_expiration: Duration::from_secs(60),
          segment_min_count: 1,
        },
        Arc::new(EventBus::new()),
        io_pool.clone(),
        metrics.clone(),
      )
      .await?,
    );
    let (mapper, _) = TableMapper::open_new(io_pool).await?;
    let table = mapper.meta_table();
    let config = BlockCacheConfig {
      shard_count: 1,
      capacity: 4 * PAGE_SIZE,
      buffer_size: 4 * PAGE_SIZE,
    };
    let cache = BlockCache::open(config, wal.clone(), metrics);

    let free = table.free().alloc();
    cache
      .alloc(*free, &table)
      .await?
      .commit_with(async |mut page| {
        page.reborrow().copy_from(&ORIGINAL, 0);
        append(&wal, &table, *free, page).await
      })
      .await?;
    let pointer = free.take();
    cache
      .create_flusher(wal.completed_write_seq())
      .await?
      .flush_hard()
      .await?;

    Ok(Self {
      _dir: dir,
      cache,
      wal,
      table,
      pointer,
      closed: false,
    })
  }

  async fn write(&self, data: &[u8], fail: bool) -> Result {
    let slot = self
      .cache
      .read(self.pointer, &self.table)
      .await?
      .for_write()
      .await;
    slot
      .commit_with(async |mut page| {
        page.reborrow().copy_from(data, 0);
        if fail {
          return Err(Error::Corrupted("injected failure"));
        }
        append(&self.wal, &self.table, self.pointer, page).await
      })
      .await
  }

  async fn content(&self) -> Result<Vec<u8>> {
    let slot = self.cache.read(self.pointer, &self.table).await?.for_read();
    Ok(slot.as_page().range(0..ORIGINAL.len()).to_vec())
  }

  async fn flusher(&self) -> Result<CacheFlusher> {
    self
      .cache
      .create_flusher(self.wal.completed_write_seq())
      .await
  }

  async fn dirty_count(&self) -> Result<usize> {
    Ok(self.flusher().await?.remaining())
  }

  async fn close(mut self) {
    self.wal.close().await;
    self.closed = true;
  }
}
impl Drop for Fixture {
  fn drop(&mut self) {
    if self.closed {
      return;
    }
    block_on(self.wal.close());
  }
}

#[tokio::test]
async fn failed_commit_keeps_previous_page() -> Result {
  let fixture = Fixture::new().await?;

  assert!(fixture.write(&CHANGED, true).await.is_err());
  assert_eq!(fixture.content().await?, ORIGINAL);
  fixture.close().await;
  Ok(())
}

#[tokio::test]
async fn failed_commit_releases_slot() -> Result {
  let fixture = Fixture::new().await?;

  assert!(fixture.write(&CHANGED, true).await.is_err());
  fixture.write(&CHANGED, false).await?;
  assert_eq!(fixture.content().await?, CHANGED);
  fixture.close().await;
  Ok(())
}

#[tokio::test]
async fn failed_commit_leaves_nothing_to_flush() -> Result {
  let fixture = Fixture::new().await?;

  assert!(fixture.write(&CHANGED, true).await.is_err());
  assert_eq!(fixture.dirty_count().await?, 0);

  fixture.write(&CHANGED, false).await?;
  assert_eq!(fixture.dirty_count().await?, 1);
  fixture.close().await;
  Ok(())
}

#[tokio::test]
async fn rewritten_block_stays_dirty() -> Result {
  let fixture = Fixture::new().await?;
  fixture.write(&CHANGED, false).await?;

  let mut flusher = fixture.flusher().await?;
  fixture.write(&ORIGINAL, false).await?;
  flusher.flush_hard().await?;

  assert_eq!(fixture.dirty_count().await?, 1);
  fixture.close().await;
  Ok(())
}
