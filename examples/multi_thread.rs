use std::{sync::Arc, time::Instant};

use lfdb::EngineBuilder;
use rand::{rng, seq::IteratorRandom};
use rayon::ThreadPoolBuilder;

struct DebugLogger;
impl log::Log for DebugLogger {
  fn enabled(&self, _: &log::Metadata) -> bool {
    true
  }

  fn log(&self, record: &log::Record) {
    println!("[{}] {}", record.level(), record.args())
  }

  fn flush(&self) {}
}
fn main() {
  let _ = log::set_logger(&DebugLogger);
  log::set_max_level(log::LevelFilter::Trace);
  let engine = Arc::new(
    EngineBuilder::new("./.local")
      .block_cache_memory_capacity(512 << 20)
      .block_cache_shard_count(1 << 8)
      .wal_file_size(32 << 20)
      .open()
      .expect("bootstrap error"),
  );

  let table = "test";
  {
    let mut tx = engine.new_tx().unwrap();
    tx.open_table(table).unwrap();
    tx.commit().unwrap();
  }

  let count = 300_000_usize;
  let rng = &mut rng();
  let keys = (0..count)
    .map(|i| format!("123{:0>6}", i).as_bytes().to_vec())
    .choose_multiple(rng, count);

  let threads_count = 1000;
  let pool = ThreadPoolBuilder::new()
    .num_threads(threads_count)
    .thread_name(|i| format!("{i}th thread"))
    .stack_size(2 << 20)
    .build()
    .unwrap();

  let start = Instant::now();
  pool.in_place_scope(|s| {
    for k in keys.iter().cloned() {
      let engine = &engine;
      s.spawn(move |_| {
        let mut r = engine.new_tx().expect("start error");
        let ta = r.table(table).expect("table error");
        ta.insert(k.clone(), k).expect("insert error");
        r.commit().expect("commit error");
      });
    }
  });
  let end = Instant::now();
  println!(
    "{} ms, {} tps",
    (end - start).as_millis(),
    count / ((end - start).as_secs() as usize)
  );
  {
    let mut total = 0;
    let mut found_eq = 0;
    let mut found_ne = 0;
    let mut not_found = 0;
    let mut t = engine.new_tx().expect("scan start error");
    let tt = t.table(table).expect("table error");

    let mut iter = tt.range::<[_]>(..).expect("scan create error");
    while let Ok(Some(_)) = iter.try_next() {
      total += 1;
    }
    println!("total {}", total);
    for key in keys {
      match tt.get(&key).unwrap() {
        Some(v) if v == key => found_eq += 1,
        Some(_) => found_ne += 1,
        None => not_found += 1,
      }
    }

    t.commit().expect("scan commit error");
    println!(
      "
found and key equal: {found_eq}
found and key not equal: {found_ne}
not found: {not_found}"
    );
  }

  println!("{}", engine.metrics());
  drop(engine);
  println!("done");
}
