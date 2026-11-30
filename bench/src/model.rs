//! What both stores' tables share: the run's settings, part names, and request counters.

use std::cell::Cell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64};

use hdrhistogram::Histogram;

#[derive(Clone, Debug)]
pub struct Cfg {
    pub endpoints: String,
    pub key: String,
    pub run: String,
    pub tenants: usize,
    pub tables: usize,
    /// Replicas per table. Keeper records each replica's parts and queue; an `inodedb` disk's readers write nothing.
    pub replicas: usize,
    /// ClickHouse servers, each with one session or client that its tables share.
    pub servers: usize,
    /// A table merges its parts once it holds this many.
    pub merge_parts: usize,
    /// How long a merged-away part stays before cleanup removes it.
    pub lifetime_secs: u64,
    /// Deduplication: the newest this many hashes or tokens stay, and none older than the seconds.
    pub dedup_window: usize,
    pub dedup_window_secs: u64,
    pub session_timeout_ms: i32,
    /// InodeDB keeps every file's bytes in S3, as with `inodedb_inline_file_max_bytes` = 0; records name blobs.
    pub blobs: bool,
}

#[derive(Clone, Debug)]
pub struct Part {
    pub min: u64,
    pub max: u64,
    pub level: u32,
}

impl Part {
    pub fn name(&self) -> String {
        format!("all_{}_{}_{}", self.min, self.max, self.level)
    }

    pub fn parse(name: &str) -> Part {
        let mut it = name.split('_').skip(1);
        let min = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        let max = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        let level = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        Part { min, max, level }
    }

    pub fn merged(sources: &[Part]) -> Part {
        Part {
            min: sources.iter().map(|p| p.min).min().unwrap_or(0),
            max: sources.iter().map(|p| p.max).max().unwrap_or(0),
            level: sources.iter().map(|p| p.level).max().unwrap_or(0) + 1,
        }
    }
}

/// Requests sent. For Keeper a write is a request Raft orders, and `Multi` counts once; for InodeDB a write is a
/// commit and `ops` counts the ops in it.
#[derive(Default)]
pub struct Stats {
    pub writes: AtomicU64,
    pub reads: AtomicU64,
    pub ops: AtomicU64,
    pub retries: AtomicU64,
    pub reconnects: AtomicU64,
    pub bg_errors: AtomicU64,
    /// Keeper: how long each log entry took to reach a replica, from the commit that wrote it to the replica's
    /// record of the part, in microseconds; recorded once the warmup ends.
    pub lag: Mutex<Option<Histogram<u64>>>,
    /// Keeper: log entries some replica has yet to execute.
    pub backlog: AtomicI64,
}

thread_local! {
    static RNG: Cell<u64> = Cell::new({
        let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64;
        let id = std::thread::current().id();
        let h = format!("{id:?}").bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        (t ^ h) | 1
    });
}

/// xorshift64*, per thread.
pub fn rand_u64() -> u64 {
    RNG.with(|r| {
        let mut x = r.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        r.set(x);
        x.wrapping_mul(0x2545F4914F6CDD1D)
    })
}
