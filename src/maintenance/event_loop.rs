use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  thread::Builder,
  time::{Duration, Instant},
};

use crate::{
  background::{
    block_on, block_on_with, join, EventBus, EventRouter, ThreadSlot, ThreadWaker,
    UnwindSpawner,
  },
  utils::{error, info},
  Result,
};

use super::{Checkpoint, Compactor, GarbageCollector};

pub struct EventLoop {
  closed: Arc<AtomicBool>,
  thread: ThreadSlot<Result>,
}
impl EventLoop {
  pub fn new(
    event_bus: Arc<EventBus>,
    checkpoint: Arc<Checkpoint>,
    garbage_collector: Arc<GarbageCollector>,
    compactor: Arc<Compactor>,
  ) -> Self {
    let closed = Arc::new(AtomicBool::new(false));
    let handle = Builder::new()
      .name("event loop".to_string())
      .stack_size(2 << 20)
      .spawn_unwind(create_event_loop(
        event_bus,
        checkpoint,
        garbage_collector,
        compactor,
        closed.clone(),
      ));
    Self {
      closed,
      thread: ThreadSlot::new(handle),
    }
  }
  pub fn close(&self) {
    let Some(handle) = self.thread.close() else {
      return;
    };

    self.closed.fetch_or(true, Ordering::Relaxed);
    handle.thread().unpark();
    if let Err(err) = handle.join().unwrap() {
      error!("event loop closed with error: {err}");
    }
  }
}

const TICK_SIZE: Duration = Duration::from_millis(500);

const fn create_event_loop(
  event_bus: Arc<EventBus>,
  checkpoint: Arc<Checkpoint>,
  garbage_collector: Arc<GarbageCollector>,
  compactor: Arc<Compactor>,
  closed: Arc<AtomicBool>,
) -> impl FnOnce() -> Result {
  move || {
    let mut event_router = EventRouter::new(&event_bus);
    let mut last = Instant::now();
    let waker = ThreadWaker::init();

    while !closed.load(Ordering::Relaxed) {
      unsafe { event_router.run_tick() };

      let now = Instant::now();
      if now - last >= TICK_SIZE {
        last = now;

        let ticks = unsafe {
          join!(
            checkpoint.run_tick(),
            garbage_collector.run_tick(),
            compactor.run_tick()
          )
        };
        block_on_with(ticks, &waker);
      }

      if closed.load(Ordering::Relaxed) {
        break;
      }
      let Some(dur) = (last + TICK_SIZE).checked_duration_since(Instant::now()) else {
        continue;
      };
      event_router.register_waker(&waker);
      if event_router.has_events() {
        continue;
      }
      ThreadWaker::park_timeout(dur);
    }

    info!("event loop started to close.");
    block_on(compactor.close())?;
    info!("compactor closed.");
    garbage_collector.close();
    info!("gc closed.");
    block_on(checkpoint.close())?;
    info!("checkpoint closed.");
    Ok(())
  }
}
