//! A retention pass over logs and events: the batch that finds expired rows,
//! and the last batch of a pass, which finds none. Both run inside the writer,
//! so their time is how long every other write waits.

use std::time::{Duration, Instant};

use cereyan_store::{NewEvent, NewLog, Store};
use criterion::{criterion_group, criterion_main, Criterion};

const LOGS: i64 = 500_000;
const EVENTS: i64 = 200_000;
/// The server's batch size for logs and events.
const BATCH: i64 = 5_000;

fn logs(run: i64, from: i64, n: i64) -> Vec<NewLog> {
    (from..from + n)
        .map(|i| NewLog {
            run_id: run,
            task_run_id: None,
            task_run_external_id: None,
            level: 20,
            logger: "bench".into(),
            timestamp: i,
            message: "a line of an ordinary length, as a flow would log it".into(),
        })
        .collect()
}

fn events(n: i64) -> Vec<NewEvent> {
    (0..n)
        .map(|i| NewEvent {
            name: format!("bench.kind{}", i % 8),
            ..Default::default()
        })
        .collect()
}

fn open() -> (tempfile::TempDir, Store, i64) {
    let dir = tempfile::TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let flow = store
        .upsert_flow("bench", "flow", "m", "/d", None, "[]", "{}")
        .unwrap();
    let (run, _) = store.create_run(flow, "r", "{}", "[]").unwrap();
    for chunk in 0..LOGS / 10_000 {
        store
            .append_logs(logs(run, chunk * 10_000, 10_000))
            .unwrap();
    }
    for _ in 0..EVENTS / 10_000 {
        store.append_events(events(10_000)).unwrap();
    }
    (dir, store, run)
}

fn bench_retention(c: &mut Criterion) {
    let (_dir, store, run) = open();
    let mut group = c.benchmark_group("retention");
    group.sample_size(10);

    // Nothing is old enough: the statement walks the table to learn that.
    group.bench_function("logs, none expired (500k rows)", |b| {
        b.iter(|| assert_eq!(store.delete_expired("log", -1, BATCH).unwrap(), 0))
    });
    group.bench_function("events, none expired (200k rows)", |b| {
        b.iter(|| assert_eq!(store.delete_expired("event", -1, BATCH).unwrap(), 0))
    });

    // A batch of expired rows; what was deleted is put back outside the timing.
    let mut next = LOGS;
    group.bench_function("logs, one batch of 5k expired", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let start = Instant::now();
                let n = store.delete_expired("log", i64::MAX, BATCH).unwrap();
                total += start.elapsed();
                assert_eq!(n as i64, BATCH);
                store.append_logs(logs(run, next, BATCH)).unwrap();
                next += BATCH;
            }
            total
        })
    });
    group.bench_function("events, one batch of 5k expired", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let start = Instant::now();
                let n = store.delete_expired("event", i64::MAX, BATCH).unwrap();
                total += start.elapsed();
                assert_eq!(n as i64, BATCH);
                store.append_events(events(BATCH)).unwrap();
            }
            total
        })
    });
    group.finish();
}

criterion_group!(benches, bench_retention);
criterion_main!(benches);
