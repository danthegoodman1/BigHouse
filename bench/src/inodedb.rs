//! MergeTree on an `inodedb` disk with shared writers: each table's inserts, merges and cleanup, request for request
//! as the disk sends them. Each server holds one InodeDB client, which every table on it shares, as a ClickHouse
//! server's disk does. Readers see the writer's tree and write nothing, so replicas add no requests here.

use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::join_all;
use inodedb::{Client, Cond, Op, Retry};

use crate::model::{Cfg, Part, Stats, rand_u64};

/// The record sizes of a 1,000-row part's files on an `inodedb` disk, each inline, as `idb ls -l` lists them.
const PART_FILES: [(&str, usize); 11] = [
    ("checksums.txt", 350),
    ("columns.txt", 85),
    ("columns_substreams.txt", 145),
    ("count.txt", 26),
    ("data.bin", 10332),
    ("data.cmrk4", 103),
    ("default_compression_codec.txt", 32),
    ("metadata_version.txt", 23),
    ("primary.cidx", 92),
    ("serialization.json", 331),
    ("statistics.packed", 5462),
];
/// A merged part's `data.bin` outgrows `inodedb_inline_file_max_bytes` and moves to S3; its record names the blob.
const BLOB_RECORD: usize = 120;

struct State {
    counter: u64,
    counter_version: u64,
    active: Vec<Part>,
    merging: bool,
    outdated: Vec<(String, Instant)>,
    tokens: VecDeque<(String, Instant)>,
}

pub struct Table {
    tree: String,
    coord: String,
    owner: String,
    owner_version: u64,
    client: Client,
    insert_lock: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

pub struct Store {
    pub tables: Vec<Arc<Table>>,
    cfg: Cfg,
    stats: Arc<Stats>,
    files: Vec<(String, Bytes)>,
    merged_files: Vec<(String, Bytes)>,
}

fn random_bytes(n: usize) -> Bytes {
    let mut out = Vec::with_capacity(n + 8);
    while out.len() < n {
        out.extend_from_slice(&rand_u64().to_le_bytes());
    }
    out.truncate(n);
    Bytes::from(out)
}

fn err(e: inodedb::Error) -> String {
    e.to_string()
}

impl Store {
    pub async fn open(cfg: Cfg, stats: Arc<Stats>) -> Result<Arc<Store>, String> {
        let retry = Retry {
            attempt_timeout: Duration::from_secs(10),
            deadline: Duration::from_secs(120),
            first_delay: Duration::from_millis(20),
            max_delay: Duration::from_secs(1),
        };
        let mut clients = Vec::new();
        let endpoints: Vec<&str> = cfg.endpoints.split(',').collect();
        for s in 0..cfg.servers {
            // The disk's home endpoint is the first; the client follows a standby's `NotWriter` to the writer.
            let client = Client::builder(endpoints[0], cfg.key.clone()).retry(retry.clone()).connect().await.map_err(err)?;
            let _ = s;
            clients.push(client);
        }
        let admin = &clients[0];
        let run = format!("bench/{}", cfg.run);
        admin.commit([Op::mkdir(&run).parents()]).await.map_err(err)?;
        // Each tenant is a disk: its tree, its coordination files, and the owner file that fences its writers.
        let mut owners = Vec::new();
        for t in 0..cfg.tenants {
            let root = format!("{run}/{t}");
            let owner = format!("{root}/owner");
            let commit = admin
                .commit([
                    Op::mkdir(format!("{root}/tree/store")).parents(),
                    Op::mkdir(format!("{root}/coord/store")).parents(),
                    Op::mkdir(format!("{root}/trash")).parents(),
                    Op::put(&owner, Bytes::from_static(b"shared bench")),
                ])
                .await
                .map_err(err)?;
            owners.push((owner, commit.version));
        }
        let mut tables = Vec::new();
        for i in 0..cfg.tables {
            let tenant = i % cfg.tenants;
            let uuid = format!("{:016x}{:016x}", rand_u64(), rand_u64());
            let rel = format!("store/{}/{uuid}", &uuid[..3]);
            tables.push(Arc::new(Table {
                tree: format!("{run}/{tenant}/tree/{rel}"),
                coord: format!("{run}/{tenant}/coord/{rel}"),
                owner: owners[tenant].0.clone(),
                owner_version: owners[tenant].1,
                client: clients[i % clients.len()].clone(),
                insert_lock: tokio::sync::Mutex::new(()),
                state: Mutex::new(State {
                    counter: 0,
                    counter_version: 0,
                    active: Vec::new(),
                    merging: false,
                    outdated: Vec::new(),
                    tokens: VecDeque::new(),
                }),
            }));
        }
        let blobs = cfg.blobs;
        let files = PART_FILES
            .iter()
            .map(|(name, size)| (name.to_string(), random_bytes(if blobs { BLOB_RECORD } else { *size })))
            .collect();
        let merged_files = PART_FILES
            .iter()
            .map(|(name, size)| (name.to_string(), random_bytes(if blobs || *name == "data.bin" { BLOB_RECORD } else { *size })))
            .collect();
        let store = Arc::new(Store { tables, cfg, stats, files, merged_files });
        store.create_tables().await?;
        Ok(store)
    }

    /// Creates each table's directories and coordination files, as `CREATE TABLE` does, many tables at once.
    async fn create_tables(&self) -> Result<(), String> {
        for chunk in self.tables.chunks(64) {
            let results = join_all(chunk.iter().map(|table| async move {
                let commit = table
                    .client
                    .commit([
                        Op::mkdir(format!("{}/detached", table.tree)).parents(),
                        Op::put(format!("{}/format_version.txt", table.tree), Bytes::from_static(b"1")),
                        Op::mkdir(format!("{}/tokens", table.coord)).parents(),
                        Op::mkdir(format!("{}/claims", table.coord)).parents(),
                        Op::put(format!("{}/block_number", table.coord), Bytes::from_static(b"0")).create(),
                    ])
                    .await
                    .map_err(err)?;
                table.state.lock().unwrap().counter_version = commit.version;
                Ok::<(), String>(())
            }))
            .await;
            for result in results {
                result?;
            }
        }
        Ok(())
    }

    fn commit_counted(&self, ops: usize) {
        self.stats.writes.fetch_add(1, Ordering::Relaxed);
        self.stats.ops.fetch_add(ops as u64, Ordering::Relaxed);
    }

    fn read_counted(&self) {
        self.stats.reads.fetch_add(1, Ordering::Relaxed);
    }

    /// Fills a table with what steady inserts leave: `parts` active parts and `tokens` deduplication tokens.
    pub async fn fill(&self, t: usize, parts: usize, tokens: usize) -> Result<(), String> {
        let table = &self.tables[t];
        let now = Instant::now();
        let mut part_list = Vec::new();
        let mut ops = Vec::new();
        for b in 0..parts {
            let part = Part { min: b as u64 * 10, max: b as u64 * 10 + 9, level: 1 };
            let dir = format!("{}/{}", table.tree, part.name());
            ops.push(Op::mkdir(&dir));
            for (name, value) in &self.merged_files {
                ops.push(Op::put(format!("{dir}/{name}"), value.clone()));
            }
            part_list.push(part);
        }
        let mut names = Vec::new();
        for _ in 0..tokens {
            let id = format!("all_{}_{}", rand_u64(), rand_u64());
            ops.push(Op::put(format!("{}/tokens/{id}", table.coord), Bytes::from_static(b"all_0_0_0")));
            names.push((id, now));
        }
        // Batches of the size an inline 1,000-row part's commit has.
        let mut batch = Vec::new();
        let mut bytes = 0;
        for op in ops {
            batch.push(op);
            bytes += 200;
            if batch.len() >= 1000 || bytes > 2_000_000 {
                table.client.commit(std::mem::take(&mut batch)).await.map_err(err)?;
                bytes = 0;
            }
        }
        if !batch.is_empty() {
            table.client.commit(batch).await.map_err(err)?;
        }
        let mut state = table.state.lock().unwrap();
        state.active = part_list;
        state.tokens = names.into_iter().collect();
        Ok(())
    }

    /// One insert as the client sees it: the disk checks the temporary directory is free, then commits the part's
    /// directory and files, its rename to its final name, the table's next block number and the deduplication
    /// token in one batch, fenced on the owner file. Retries a batch that lost the block number to another writer.
    pub async fn insert(self: &Arc<Self>, t: usize) -> Result<u32, String> {
        let table = self.tables[t].clone();
        let _serial = table.insert_lock.lock().await;
        let token = format!("all_{}_{}", rand_u64(), rand_u64());
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            let (block, counter_version) = {
                let state = table.state.lock().unwrap();
                (state.counter + 1, state.counter_version)
            };
            let part = Part { min: block, max: block, level: 0 };
            let name = part.name();
            let tmp = format!("{}/tmp_insert_{name}", table.tree);
            self.read_counted();
            let _ = table.client.stat(tmp.as_str()).await;
            let counter = format!("{}/block_number", table.coord);
            let mut batch = table.client.batch().when(Cond::version_is(&table.owner, table.owner_version)).all_or_nothing();
            batch.push(Op::mkdir(&tmp));
            for (file, value) in &self.files {
                batch.push(Op::put(format!("{tmp}/{file}"), value.clone()));
            }
            batch.push(Op::rename(&tmp, format!("{}/{name}", table.tree)));
            batch.push(Op::put(&counter, Bytes::from(block.to_string())).replace().if_(Cond::version_is(&counter, counter_version)));
            batch.push(Op::put(format!("{}/tokens/{token}", table.coord), Bytes::from(name.clone())).create());
            self.commit_counted(batch.len());
            let commit = batch.commit().await.map_err(err)?;
            if !commit.committed {
                // Another writer took the number: read the counter and go again.
                self.stats.retries.fetch_add(1, Ordering::Relaxed);
                self.read_counted();
                let inode = table.client.stat(counter.as_str()).await.map_err(err)?;
                let value = table.client.read(counter.as_str()).await.map_err(err)?;
                let mut state = table.state.lock().unwrap();
                state.counter = String::from_utf8_lossy(&value.value).trim().parse().unwrap_or(state.counter);
                state.counter_version = inode.version;
                continue;
            }
            self.after_insert(&table, part, commit.version, token);
            return Ok(attempts);
        }
    }

    fn after_insert(self: &Arc<Self>, table: &Arc<Table>, part: Part, version: u64, token: String) {
        let mut state = table.state.lock().unwrap();
        state.counter = part.max;
        state.counter_version = version;
        state.tokens.push_back((token, Instant::now()));
        state.active.push(part);
        if state.active.len() >= self.cfg.merge_parts && !state.merging {
            state.merging = true;
            let sources: Vec<Part> = std::mem::take(&mut state.active);
            let result = Part::merged(&sources);
            state.active.push(result.clone());
            let store = self.clone();
            let table = table.clone();
            tokio::spawn(async move {
                if let Err(e) = store.merge(&table, &sources, &result).await {
                    store.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
                    eprintln!("merge in {}: {e}", table.tree);
                }
                table.state.lock().unwrap().merging = false;
            });
        }
    }

    /// A shared writer's merge: claim the sources, write the merged part under a temporary name, then rename it
    /// while still holding the claims, which become `done`.
    async fn merge(&self, table: &Table, sources: &[Part], result: &Part) -> Result<(), String> {
        let c = &table.client;
        let owner = Cond::version_is(&table.owner, table.owner_version);
        let claim = |p: &Part| format!("{}/claims/{}", table.coord, p.name());
        self.read_counted();
        let _ = c.read_many(sources.iter().map(|p| (claim(p).into(), None))).await;
        let mut batch = c.batch().when(owner.clone()).all_or_nothing();
        for p in sources {
            batch = batch.when(Cond::is_dir(format!("{}/{}", table.tree, p.name())));
        }
        let held = Bytes::from(format!("held bench {} {}", u64::MAX, result.name()));
        for p in sources {
            batch.push(Op::put(claim(p), held.clone()).create());
        }
        self.commit_counted(batch.len());
        let claimed = batch.commit().await.map_err(err)?;
        if !claimed.committed {
            return Err("lost a claim".into());
        }
        let tmp = format!("{}/tmp_merge_{}", table.tree, result.name());
        self.read_counted();
        let _ = c.stat(tmp.as_str()).await;
        for p in sources {
            self.read_counted();
            let _ = c.list(format!("{}/{}", table.tree, p.name())).await;
        }
        let mut batch = c.batch().when(owner.clone()).all_or_nothing();
        batch.push(Op::mkdir(&tmp));
        for (file, value) in &self.merged_files {
            batch.push(Op::put(format!("{tmp}/{file}"), value.clone()));
        }
        self.commit_counted(batch.len());
        batch.commit().await.map_err(err)?;
        let target = format!("{}/{}", table.tree, result.name());
        self.read_counted();
        let _ = c.stat(target.as_str()).await;
        let mut batch = c.batch().when(owner).all_or_nothing();
        for p in sources {
            batch = batch.when(Cond::is_dir(format!("{}/{}", table.tree, p.name())));
        }
        batch.push(Op::rename(&tmp, &target));
        let done = Bytes::from(format!("done bench {}", result.name()));
        for p in sources {
            batch.push(Op::put(claim(p), done.clone()).replace().if_(Cond::version_is(claim(p), claimed.version)));
        }
        self.commit_counted(batch.len());
        let renamed = batch.commit().await.map_err(err)?;
        if !renamed.committed {
            return Err("the merge's rename was refused".into());
        }
        let now = Instant::now();
        table.state.lock().unwrap().outdated.extend(sources.iter().map(|p| (p.name(), now)));
        Ok(())
    }

    /// One cleanup pass: remove merged-away parts one commit each, as `MergeTreeData::clearPartsFromFilesystem`
    /// does, drop their claims in one batch, and expire old deduplication tokens.
    pub async fn cleanup(&self, t: usize) {
        let table = &self.tables[t];
        let c = &table.client;
        let lifetime = Duration::from_secs(self.cfg.lifetime_secs);
        let (old, expired): (Vec<String>, Vec<String>) = {
            let mut state = table.state.lock().unwrap();
            let (old, keep): (Vec<_>, Vec<_>) = state.outdated.drain(..).partition(|(_, at)| at.elapsed() >= lifetime);
            state.outdated = keep;
            let window = Duration::from_secs(self.cfg.dedup_window_secs);
            let mut expired = Vec::new();
            while state.tokens.len() > self.cfg.dedup_window || state.tokens.front().is_some_and(|(_, at)| at.elapsed() > window) {
                expired.push(state.tokens.pop_front().unwrap().0);
            }
            (old.into_iter().map(|(name, _)| name).collect(), expired)
        };
        let owner = Cond::version_is(&table.owner, table.owner_version);
        for name in &old {
            let batch = {
                let mut b = c.batch().when(owner.clone());
                b.push(Op::remove_all(format!("{}/{name}", table.tree)));
                b
            };
            self.commit_counted(1);
            if batch.commit().await.is_err() {
                self.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
        for chunk in old.chunks(1000) {
            let ops: Vec<Op> = chunk.iter().map(|name| Op::unlink(format!("{}/claims/{name}", table.coord)).if_exists()).collect();
            self.commit_counted(ops.len());
            if c.commit(ops).await.is_err() {
                self.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.read_counted();
        let _ = c.list(format!("{}/tokens", table.coord)).await;
        for chunk in expired.chunks(1000) {
            let ops: Vec<Op> = chunk.iter().map(|id| Op::unlink(format!("{}/tokens/{id}", table.coord)).if_exists()).collect();
            self.commit_counted(ops.len());
            if c.commit(ops).await.is_err() {
                self.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
