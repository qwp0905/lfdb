use super::*;

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use tokio::{sync::Barrier, task::yield_now, time::timeout};

#[tokio::test(flavor = "multi_thread")]
async fn limits_concurrent_entries() {
  const PERMITS: usize = 3;
  const THREADS: usize = 16;
  const ROUNDS: usize = 64;

  let semaphore = Arc::new(Semaphore::new(PERMITS as u32));
  let barrier = Arc::new(Barrier::new(THREADS));
  let active = Arc::new(AtomicUsize::new(0));
  let max_active = Arc::new(AtomicUsize::new(0));
  let entered = Arc::new(AtomicUsize::new(0));

  let handles = (0..THREADS)
    .map(|_| {
      let semaphore = Arc::clone(&semaphore);
      let barrier = Arc::clone(&barrier);
      let active = Arc::clone(&active);
      let max_active = Arc::clone(&max_active);
      let entered = Arc::clone(&entered);

      tokio::spawn(async move {
        barrier.wait().await;

        for _ in 0..ROUNDS {
          let _permit = semaphore.acquire().await;
          let current = active.fetch_add(1, Ordering::AcqRel) + 1;
          assert!(current <= PERMITS);

          max_active.fetch_max(current, Ordering::AcqRel);
          entered.fetch_add(1, Ordering::Relaxed);

          yield_now().await;
          active.fetch_sub(1, Ordering::AcqRel);
        }
      })
    })
    .collect::<Vec<_>>();

  for handle in handles {
    handle.await.unwrap();
  }

  assert_eq!(entered.load(Ordering::Acquire), THREADS * ROUNDS);
  assert!(max_active.load(Ordering::Acquire) <= PERMITS);
  assert_eq!(active.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn acquire_waits_until_permit_is_released() {
  let semaphore = Arc::new(Semaphore::new(1));
  let permit = semaphore.acquire().await;

  let mut handle = {
    let semaphore = Arc::clone(&semaphore);
    tokio::spawn(async move {
      let _permit = semaphore.acquire().await;
    })
  };

  assert!(timeout(Duration::from_millis(20), &mut handle)
    .await
    .is_err());

  drop(permit);
  timeout(Duration::from_secs(1), handle)
    .await
    .expect("acquire did not finish")
    .unwrap();
}
