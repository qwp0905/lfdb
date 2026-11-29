use criterion::{BenchmarkGroup, Throughput, measurement::WallTime};
use rayon::{ThreadPool, ThreadPoolBuilder};

use crate::BenchmarkDB;

const KEY_SIZE: usize = 16;
const VALUE_SIZE: usize = 256;
const SEQ_SIZE: usize = 1_000;
const CONC_SIZE: usize = 10_000;
const CONC_THREADS: usize = 128;
const TABLE: &str = "bench";

fn make_key(i: usize) -> Vec<u8> {
  format!("{i:0>width$}", width = KEY_SIZE)
    .as_bytes()
    .to_vec()
}

fn make_value(i: usize) -> Vec<u8> {
  let mut v = format!("{i:0>width$}", width = KEY_SIZE)
    .as_bytes()
    .to_vec();
  v.resize(VALUE_SIZE, b'x');
  v
}

fn worker_pool() -> ThreadPool {
  ThreadPoolBuilder::new()
    .num_threads(CONC_THREADS)
    .build()
    .unwrap()
}

const CHUNK: usize = 1000;
fn pre_load<E: BenchmarkDB>(engine: &E, count: usize) {
  engine.ensure_table(TABLE);
  let mut iter = (0..count).map(|i| (make_key(i), make_value(i)));
  loop {
    let chunk = (&mut iter).take(CHUNK).collect::<Vec<_>>();
    if chunk.is_empty() {
      break;
    }
    engine.bulk(TABLE, &chunk);
  }
}

pub fn sequential_get<E, F>(mut group: BenchmarkGroup<WallTime>, new: F)
where
  E: BenchmarkDB + Send + Sync + 'static,
  F: Fn() -> E,
{
  let keys: Vec<_> = (0..SEQ_SIZE).map(make_key).collect();

  let engine = new();
  pre_load(&engine, SEQ_SIZE);

  group
    .throughput(Throughput::Elements(SEQ_SIZE as u64))
    .bench_function("bench", |b| {
      b.iter(|| {
        for k in &keys {
          engine.get(TABLE, k);
        }
      });
    });
  group.finish();
}

pub fn sequential_insert<E, F>(mut group: BenchmarkGroup<WallTime>, new: F)
where
  E: BenchmarkDB + Send + Sync + 'static,
  F: Fn() -> E,
{
  let keys: Vec<_> = (0..SEQ_SIZE).map(make_key).collect();
  let values: Vec<_> = (0..SEQ_SIZE).map(make_value).collect();

  let engine = new();

  group
    .throughput(Throughput::Elements(SEQ_SIZE as u64))
    .bench_function("bench", |b| {
      b.iter(|| {
        engine.ensure_table(TABLE);
        for i in 0..SEQ_SIZE {
          engine.insert(TABLE, keys[i].clone(), values[i].clone());
        }
        engine.drop_table(TABLE);
      });
    });
  group.finish();
}

pub fn sequential_update<E, F>(mut group: BenchmarkGroup<WallTime>, new: F)
where
  E: BenchmarkDB + Send + Sync + 'static,
  F: Fn() -> E,
{
  let keys: Vec<_> = (0..SEQ_SIZE).map(make_key).collect();
  let values: Vec<_> = (0..SEQ_SIZE).map(make_value).collect();

  let engine = new();
  pre_load(&engine, SEQ_SIZE);

  group
    .throughput(Throughput::Elements(SEQ_SIZE as u64))
    .bench_function("bench", |b| {
      b.iter(|| {
        for i in 0..SEQ_SIZE {
          engine.insert(TABLE, keys[i].clone(), values[i].clone());
        }
      });
    });
  group.finish();
}

pub fn concurrent_get<E, F>(mut group: BenchmarkGroup<WallTime>, new: F)
where
  E: BenchmarkDB + Send + Sync + 'static,
  F: Fn() -> E,
{
  let keys: Vec<_> = (0..CONC_SIZE).map(make_key).collect();

  let engine = new();
  pre_load(&engine, CONC_SIZE);

  let pool = worker_pool();
  group
    .throughput(Throughput::Elements(CONC_SIZE as u64))
    .bench_function("bench", |b| {
      b.iter(|| {
        pool.in_place_scope(|s| {
          for k in &keys {
            let engine = &engine;
            s.spawn(move |_| engine.get(TABLE, k));
          }
        });
      });
    });
  group.finish();
}

pub fn concurrent_insert<E, F>(mut group: BenchmarkGroup<WallTime>, new: F)
where
  E: BenchmarkDB + Send + Sync + 'static,
  F: Fn() -> E,
{
  let keys: Vec<_> = (0..CONC_SIZE).map(make_key).collect();
  let values: Vec<_> = (0..CONC_SIZE).map(make_value).collect();

  let engine = new();

  let pool = worker_pool();
  group
    .throughput(Throughput::Elements(CONC_SIZE as u64))
    .bench_function("bench", |b| {
      b.iter(|| {
        engine.ensure_table(TABLE);
        pool.in_place_scope(|s| {
          for i in 0..CONC_SIZE {
            let (k, v) = (keys[i].clone(), values[i].clone());
            let engine = &engine;
            s.spawn(move |_| engine.insert(TABLE, k, v));
          }
        });
        engine.drop_table(TABLE);
      });
    });
  group.finish();
}

pub fn concurrent_update<E, F>(mut group: BenchmarkGroup<WallTime>, new: F)
where
  E: BenchmarkDB + Send + Sync + 'static,
  F: Fn() -> E,
{
  let keys: Vec<_> = (0..CONC_SIZE).map(make_key).collect();
  let values: Vec<_> = (0..CONC_SIZE).map(make_value).collect();

  let engine = new();
  pre_load(&engine, CONC_SIZE);

  let pool = worker_pool();
  group
    .throughput(Throughput::Elements(CONC_SIZE as u64))
    .bench_function("bench", |b| {
      b.iter(|| {
        pool.in_place_scope(|s| {
          for i in 0..CONC_SIZE {
            let (k, v) = (keys[i].clone(), values[i].clone());
            let engine = &engine;
            s.spawn(move |_| engine.insert(TABLE, k, v));
          }
        });
      });
    });
  group.finish();
}
