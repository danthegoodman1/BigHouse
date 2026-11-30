//! Drives ClickHouse-shaped metadata work against Keeper or InodeDB and reports each insert's latency.
//!
//!     metabench keeper|inodedb --endpoints A,B,C [--key KEY] --run NAME --tables N [options]
//!
//! It creates the run's tables, optionally fills them with steady state (`--fill-parts`, `--fill-dedup`,
//! `--fill-log`), prints a `ready` line, waits for a line on stdin with `--pause`, prints `started` once the warmup
//! ends, then runs inserts:
//!
//! - `--writers W`: W loops, each inserting into its own tables one insert after another (closed loop);
//! - `--rate R`: R inserts a second spread over the tables in turn, each timed from when it was due (open loop);
//! - `--hot-tables H --hot-writers W`: H more tables that W loops insert into as fast as they can, timed apart.
//!
//! Every table merges, and cleans up every `--cleanup-secs`, as ClickHouse does. The last line is a JSON object
//! with the insert latencies, a per-second series, and the requests sent.

mod inodedb;
mod keeper;
mod model;
mod zk;

use std::collections::HashMap;
use std::io::BufRead;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::join_all;
use hdrhistogram::Histogram;
use serde_json::{Value, json};

use model::{Cfg, Stats, rand_u64};

#[derive(Clone)]
enum Store {
    Keeper(Arc<keeper::Store>),
    Inodedb(Arc<inodedb::Store>),
}

impl Store {
    async fn insert(&self, t: usize) -> Result<u32, String> {
        match self {
            Store::Keeper(s) => s.insert(t).await,
            Store::Inodedb(s) => s.insert(t).await,
        }
    }

    async fn cleanup(&self, t: usize) {
        match self {
            Store::Keeper(s) => s.cleanup(t).await,
            Store::Inodedb(s) => s.cleanup(t).await,
        }
    }

    async fn fill(&self, t: usize, parts: usize, dedup: usize, log: usize) -> Result<(), String> {
        match self {
            Store::Keeper(s) => s.fill(t, parts, dedup, log).await,
            Store::Inodedb(s) => s.fill(t, parts, dedup).await,
        }
    }
}

/// Insert latencies after the warmup, in microseconds: all of them, and each second's.
struct Recorder {
    start: Instant,
    total: Histogram<u64>,
    seconds: Vec<Histogram<u64>>,
    errors: Vec<u64>,
    retried: u64,
}

impl Recorder {
    fn new(start: Instant) -> Recorder {
        Recorder { start, total: hist(), seconds: Vec::new(), errors: Vec::new(), retried: 0 }
    }

    fn record(&mut self, done: Instant, latency: Duration, result: &Result<u32, String>) {
        if done < self.start {
            return;
        }
        let second = (done - self.start).as_secs() as usize;
        while self.seconds.len() <= second {
            self.seconds.push(hist());
            self.errors.push(0);
        }
        match result {
            Ok(attempts) => {
                let us = latency.as_micros().max(1) as u64;
                self.total.saturating_record(us);
                self.seconds[second].saturating_record(us);
                if *attempts > 1 {
                    self.retried += 1;
                }
            }
            Err(_) => self.errors[second] += 1,
        }
    }

    fn report(&self, seconds: f64) -> Value {
        let ms = |h: &Histogram<u64>, q: f64| (h.value_at_quantile(q) as f64 / 1000.0 * 1000.0).round() / 1000.0;
        let series: Vec<Value> = self
            .seconds
            .iter()
            .zip(&self.errors)
            .enumerate()
            .map(|(t, (h, e))| {
                json!({"t": t, "n": h.len(), "errors": e, "p50": ms(h, 0.5), "p99": ms(h, 0.99), "max": (h.max() as f64 / 1000.0)})
            })
            .collect();
        let h = &self.total;
        json!({
            "inserts": h.len(),
            "errors": self.errors.iter().sum::<u64>(),
            "retried_inserts": self.retried,
            "seconds": seconds,
            "rate": h.len() as f64 / seconds,
            "latency_ms": {
                "mean": (h.mean() / 1000.0 * 1000.0).round() / 1000.0,
                "p50": ms(h, 0.5), "p90": ms(h, 0.9), "p99": ms(h, 0.99), "p999": ms(h, 0.999),
                "p9999": ms(h, 0.9999), "max": h.max() as f64 / 1000.0,
            },
            "series": series,
        })
    }
}

/// Plain creates of 100-byte nodes from `concurrency` sessions, the workload of `keeper-bench`'s example, to compare
/// this client with ClickHouse's.
async fn probe_creates(endpoints: &str, concurrency: usize, duration: Duration) {
    let addr = endpoints.split(',').next().unwrap().to_string();
    let parent = format!("/probe{:x}", rand_u64());
    let setup = zk::Session::connect(&addr, 30_000).await.expect("connect");
    setup.call(zk::create(&parent, b"", zk::PERSISTENT)).await.expect("create parent");
    let end = Instant::now() + duration;
    let recorder = Arc::new(Mutex::new(Recorder::new(Instant::now())));
    let tasks = (0..concurrency).map(|_| {
        let addr = addr.clone();
        let parent = parent.clone();
        let recorder = recorder.clone();
        tokio::spawn(async move {
            let session = zk::Session::connect(&addr, 30_000).await.expect("connect");
            while Instant::now() < end {
                let began = Instant::now();
                let reply = session.call(zk::create(&format!("{parent}/{:016x}", rand_u64()), &[b'x'; 100], zk::PERSISTENT)).await;
                let done = Instant::now();
                let result = match reply {
                    Ok(r) if r.err == zk::OK => Ok(1),
                    other => Err(format!("{other:?}")),
                };
                recorder.lock().unwrap().record(done, done - began, &result);
            }
        })
    });
    join_all(tasks).await;
    let mut report = recorder.lock().unwrap().report(duration.as_secs_f64());
    report.as_object_mut().unwrap().remove("series");
    emit(json!({"event": "done", "concurrency": concurrency, "creates": report}));
}

fn hist() -> Histogram<u64> {
    Histogram::<u64>::new_with_bounds(1, 3_600_000_000, 3).unwrap()
}

fn emit(value: Value) {
    println!("{value}");
}

fn arg<T: std::str::FromStr>(args: &HashMap<String, String>, name: &str, default: T) -> T {
    args.get(name).map(|v| v.parse().unwrap_or_else(|_| panic!("--{name}: bad value {v}"))).unwrap_or(default)
}

#[tokio::main]
async fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let store_kind = argv.first().cloned().unwrap_or_default();
    let mut args = HashMap::new();
    let mut flags = Vec::new();
    let mut i = 1;
    while i < argv.len() {
        let name = argv[i].trim_start_matches("--").to_string();
        if i + 1 < argv.len() && !argv[i + 1].starts_with("--") {
            args.insert(name, argv[i + 1].clone());
            i += 2;
        } else {
            flags.push(name);
            i += 1;
        }
    }
    let cfg = Cfg {
        endpoints: args.get("endpoints").cloned().expect("--endpoints"),
        key: args.get("key").cloned().unwrap_or_default(),
        run: args.get("run").cloned().unwrap_or_else(|| format!("{:x}", rand_u64())),
        tenants: arg(&args, "tenants", 1),
        tables: arg(&args, "tables", 1),
        replicas: arg(&args, "replicas", 2),
        servers: arg(&args, "servers", 8),
        merge_parts: arg(&args, "merge-parts", 10),
        lifetime_secs: arg(&args, "lifetime-secs", 30),
        dedup_window: arg(&args, "dedup-window", 10_000),
        dedup_window_secs: arg(&args, "dedup-window-secs", 3600),
        session_timeout_ms: arg(&args, "session-timeout-ms", 30_000),
        blobs: flags.iter().any(|f| f == "blobs"),
    };
    let hot_tables: usize = arg(&args, "hot-tables", 0);
    let hot_writers: usize = arg(&args, "hot-writers", 0);
    let writers: usize = arg(&args, "writers", 0);
    let rate: f64 = arg(&args, "rate", 0.0);
    let warmup = Duration::from_secs_f64(arg(&args, "warmup", 5.0));
    let duration = Duration::from_secs_f64(arg(&args, "duration", 30.0));
    let cleanup_secs: u64 = arg(&args, "cleanup-secs", 30);
    let fill_parts: usize = arg(&args, "fill-parts", 0);
    let fill_dedup: usize = arg(&args, "fill-dedup", 0);
    let fill_log: usize = arg(&args, "fill-log", 0);

    if store_kind == "keeper-creates" {
        probe_creates(&cfg.endpoints, arg(&args, "concurrency", 1), Duration::from_secs_f64(arg(&args, "duration", 8.0))).await;
        std::process::exit(0);
    }

    let stats = Arc::new(Stats::default());
    let mut table_cfg = cfg.clone();
    table_cfg.tables = cfg.tables + hot_tables;
    let opened = Instant::now();
    let store = match store_kind.as_str() {
        "keeper" => Store::Keeper(keeper::Store::open(table_cfg, stats.clone()).await.expect("opening Keeper")),
        "inodedb" => Store::Inodedb(inodedb::Store::open(table_cfg, stats.clone()).await.expect("opening InodeDB")),
        other => panic!("unknown store {other}; use keeper or inodedb"),
    };
    let created = opened.elapsed();
    let total_tables = cfg.tables + hot_tables;

    let filled_at = Instant::now();
    if fill_parts + fill_dedup + fill_log > 0 {
        let done = Arc::new(AtomicU64::new(0));
        let tables: Vec<usize> = (0..total_tables).collect();
        for chunk in tables.chunks(256) {
            let results = join_all(chunk.iter().map(|t| {
                let store = store.clone();
                let done = done.clone();
                async move {
                    let r = store.fill(*t, fill_parts, fill_dedup, fill_log).await;
                    done.fetch_add(1, Ordering::Relaxed);
                    r
                }
            }))
            .await;
            for r in results {
                r.expect("filling a table");
            }
            let n = done.load(Ordering::Relaxed);
            if n % 2048 == 0 || n as usize == total_tables {
                eprintln!("filled {n} of {total_tables} tables in {:.1} s", filled_at.elapsed().as_secs_f64());
            }
        }
    }
    let filled = filled_at.elapsed();
    emit(json!({"event": "ready", "create_s": created.as_secs_f64(), "fill_s": filled.as_secs_f64(),
                "writes": stats.writes.load(Ordering::Relaxed), "reads": stats.reads.load(Ordering::Relaxed)}));
    if flags.iter().any(|f| f == "pause") {
        let mut line = String::new();
        std::io::stdin().lock().read_line(&mut line).ok();
    }
    if writers == 0 && rate == 0.0 && hot_writers == 0 {
        std::process::exit(0);
    }

    // Cleanup, per table, at ClickHouse's period with its random spread, from a random point in the first one.
    for t in 0..total_tables {
        let store = store.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(rand_u64() % (cleanup_secs * 1000).max(1))).await;
            loop {
                store.cleanup(t).await;
                tokio::time::sleep(Duration::from_secs(cleanup_secs) + Duration::from_millis(rand_u64() % 10_000)).await;
            }
        });
    }

    let begin = Instant::now();
    let start = begin + warmup;
    let end = start + duration;
    let quiet = Arc::new(Mutex::new(Recorder::new(start)));
    let hot = Arc::new(Mutex::new(Recorder::new(start)));
    let before = Arc::new(Mutex::new(None::<[u64; 6]>));
    let snapshot = |stats: &Stats| {
        [
            stats.writes.load(Ordering::Relaxed),
            stats.reads.load(Ordering::Relaxed),
            stats.ops.load(Ordering::Relaxed),
            stats.retries.load(Ordering::Relaxed),
            stats.reconnects.load(Ordering::Relaxed),
            stats.bg_errors.load(Ordering::Relaxed),
        ]
    };
    {
        let stats = stats.clone();
        let before = before.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(start.into()).await;
            *before.lock().unwrap() = Some(snapshot(&stats));
            *stats.lag.lock().unwrap() = Some(hist());
            emit(json!({"event": "started"}));
        });
    }

    let mut loops = Vec::new();
    // Closed loops: each writer takes its own tables in turn.
    let closed = |count: usize, first: usize, tables: usize, recorder: Arc<Mutex<Recorder>>| {
        (0..count)
            .map(|w| {
                let store = store.clone();
                let recorder = recorder.clone();
                tokio::spawn(async move {
                    let mine: Vec<usize> = (first..first + tables).filter(|t| (t - first) % count == w).collect();
                    let mut i = 0;
                    while Instant::now() < end && !mine.is_empty() {
                        let t = mine[i % mine.len()];
                        i += 1;
                        let began = Instant::now();
                        let result = store.insert(t).await;
                        let done = Instant::now();
                        if let Err(e) = &result {
                            eprintln!("insert into table {t}: {e}");
                        }
                        recorder.lock().unwrap().record(done, done - began, &result);
                    }
                })
            })
            .collect::<Vec<_>>()
    };
    if writers > 0 {
        loops.extend(closed(writers, 0, cfg.tables, quiet.clone()));
    }
    if hot_writers > 0 {
        loops.extend(closed(hot_writers, cfg.tables, hot_tables, hot.clone()));
    }
    // An open loop: each insert is due at its slot, and its latency counts from then.
    let inflight = Arc::new(AtomicU64::new(0));
    let max_inflight = Arc::new(AtomicU64::new(0));
    if rate > 0.0 {
        let store = store.clone();
        let recorder = quiet.clone();
        let inflight = inflight.clone();
        let max_inflight = max_inflight.clone();
        let tables = cfg.tables;
        loops.push(tokio::spawn(async move {
            let mut n: u64 = 0;
            let mut tasks = Vec::new();
            loop {
                let due = begin + Duration::from_secs_f64(n as f64 / rate);
                if due >= end {
                    break;
                }
                if due > Instant::now() {
                    tokio::time::sleep_until(due.into()).await;
                }
                let t = (n as usize) % tables;
                n += 1;
                let store = store.clone();
                let recorder = recorder.clone();
                let inflight = inflight.clone();
                let now_inflight = inflight.fetch_add(1, Ordering::Relaxed) + 1;
                max_inflight.fetch_max(now_inflight, Ordering::Relaxed);
                tasks.push(tokio::spawn(async move {
                    let result = store.insert(t).await;
                    let done = Instant::now();
                    inflight.fetch_sub(1, Ordering::Relaxed);
                    recorder.lock().unwrap().record(done, done - due, &result);
                }));
            }
            // Inserts still in flight at the end count when they land, up to a minute later.
            let _ = tokio::time::timeout(Duration::from_secs(60), join_all(tasks)).await;
        }));
    }
    for l in loops {
        let _ = l.await;
    }
    let seconds = duration.as_secs_f64();
    let after = snapshot(&stats);
    let b = before.lock().unwrap().unwrap_or([0; 6]);
    let delta: Vec<u64> = after.iter().zip(b.iter()).map(|(a, b)| a - b).collect();
    let mut result = json!({
        "event": "done",
        "store": store_kind,
        "params": {"blobs": cfg.blobs, "tables": cfg.tables, "tenants": cfg.tenants, "replicas": cfg.replicas, "servers": cfg.servers,
                   "writers": writers, "rate": rate, "hot_tables": hot_tables, "hot_writers": hot_writers,
                   "duration": seconds, "warmup": warmup.as_secs_f64()},
        "quiet": quiet.lock().unwrap().report(seconds),
        "requests": {"writes": delta[0], "reads": delta[1], "ops": delta[2], "retries": delta[3],
                     "reconnects": delta[4], "background_errors": delta[5]},
        "max_inflight": max_inflight.load(Ordering::Relaxed),
    });
    if let (Store::Keeper(_), Some(lag)) = (&store, stats.lag.lock().unwrap().as_ref()) {
        let ms = |q: f64| lag.value_at_quantile(q) as f64 / 1000.0;
        result["replication"] = json!({
            "entries": lag.len(), "backlog": stats.backlog.load(Ordering::Relaxed),
            "lag_ms": {"p50": ms(0.5), "p99": ms(0.99), "max": lag.max() as f64 / 1000.0},
        });
    }
    if hot_writers > 0 {
        result["hot"] = hot.lock().unwrap().report(seconds);
    }
    emit(result);
    std::process::exit(0);
}
