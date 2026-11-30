//! `ReplicatedMergeTree` on Keeper: each table's inserts, replication, merges and cleanup, request for request as
//! ClickHouse 26.10 sends them and `system.zookeeper_log` records them (KEEPER.md lists them). Each server holds one
//! session, which every table on it shares, and runs its replicas' queue entries in a fetch pool of 16, as a
//! ClickHouse server does.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::join_all;
use tokio::sync::{RwLock, mpsc};

use crate::model::{Cfg, Part, Stats, rand_u64};
use crate::zk::{self, Req, Session};

/// A ClickHouse server: one Keeper session, replaced by a new one on another node when it is lost.
pub struct Server {
    addrs: Vec<String>,
    timeout_ms: i32,
    current: RwLock<Conn>,
    epoch: AtomicU64,
    reconnect: tokio::sync::Mutex<()>,
    replicas: Mutex<Vec<(Arc<Table>, usize)>>,
    /// The server's fetch pool, `background_fetches_pool_size` threads, which every table's queue shares.
    pool: Arc<tokio::sync::Semaphore>,
    stats: Arc<Stats>,
}

/// ClickHouse's `background_fetches_pool_size`.
const FETCH_POOL: usize = 16;

#[derive(Clone)]
struct Conn {
    session: Arc<Session>,
    /// The node every commit checks, which ends with the session that made it.
    session_node: String,
    epoch: u64,
}

impl Server {
    async fn open(addrs: &[String], first: usize, timeout_ms: i32, stats: Arc<Stats>) -> Result<Arc<Server>, String> {
        let conn = Self::connect(addrs, first, timeout_ms, 0).await?;
        Ok(Arc::new(Server {
            addrs: addrs.to_vec(),
            timeout_ms,
            current: RwLock::new(conn),
            epoch: AtomicU64::new(0),
            reconnect: tokio::sync::Mutex::new(()),
            replicas: Mutex::new(Vec::new()),
            pool: Arc::new(tokio::sync::Semaphore::new(FETCH_POOL)),
            stats,
        }))
    }

    async fn connect(addrs: &[String], first: usize, timeout_ms: i32, epoch: u64) -> Result<Conn, String> {
        let mut last = String::new();
        for i in 0..addrs.len() * 50 {
            let addr = &addrs[(first + i) % addrs.len()];
            match Session::connect(addr, timeout_ms).await {
                Ok(session) => {
                    for parent in ["/clickhouse", "/clickhouse/sessions", "/clickhouse/sessions/zookeeper"] {
                        let _ = session.call(zk::create(parent, b"", zk::PERSISTENT)).await;
                    }
                    let session_node = format!("/clickhouse/sessions/zookeeper/{:016x}{:016x}", rand_u64(), rand_u64());
                    match session.call(zk::create(&session_node, b"", zk::EPHEMERAL)).await {
                        Ok(r) if r.err == zk::OK => {
                            return Ok(Conn { session: Arc::new(session), session_node, epoch });
                        }
                        Ok(r) => last = format!("{addr}: creating the session node: {}", r.err),
                        Err(e) => last = format!("{addr}: creating the session node: {e}"),
                    }
                    session.abandon();
                }
                Err(e) => last = e,
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(last)
    }

    async fn conn(&self) -> Conn {
        self.current.read().await.clone()
    }

    /// Sends one request on the current session, counting it.
    async fn call(&self, conn: &Conn, req: Req) -> Result<zk::Reply, i32> {
        if req.is_write() {
            self.stats.writes.fetch_add(1, Ordering::Relaxed);
        } else {
            self.stats.reads.fetch_add(1, Ordering::Relaxed);
        }
        let reply = conn.session.call(req).await?;
        if reply.err == zk::SESSION_EXPIRED {
            return Err(zk::SESSION_EXPIRED);
        }
        Ok(reply)
    }

    /// Replaces a lost session, once for every caller that saw it fail, and reactivates the server's replicas as
    /// `ReplicatedMergeTreeRestartingThread` does.
    async fn recover(&self, failed: u64) {
        let _guard = self.reconnect.lock().await;
        if self.epoch.load(Ordering::Acquire) != failed {
            return;
        }
        self.stats.reconnects.fetch_add(1, Ordering::Relaxed);
        let old = self.conn().await;
        old.session.abandon();
        let first = (rand_u64() as usize) % self.addrs.len();
        let conn = loop {
            match Self::connect(&self.addrs, first, self.timeout_ms, failed + 1).await {
                Ok(conn) => break conn,
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        };
        let replicas = self.replicas.lock().unwrap().clone();
        for (table, replica) in replicas {
            let r = table.replica_path(replica);
            let _ = self.call(&conn, zk::get(&format!("{r}/is_active"), false)).await;
            let _ = self.call(&conn, zk::remove(&format!("{r}/is_active"))).await;
            let _ = self
                .call(&conn, zk::multi(vec![zk::create(&format!("{r}/is_active"), b"", zk::EPHEMERAL), zk::set(&format!("{r}/host"), HOST)]))
                .await;
        }
        *self.current.write().await = conn;
        self.epoch.store(failed + 1, Ordering::Release);
    }
}

const HOST: &[u8] = b"host: 127.0.0.1\nport: 9009\ntcp_port: 9000\ndatabase: default\ntable: t\nscheme: http\n";
const LOG_INSERT: usize = 114;
const LOG_MERGE: usize = 166;
const PART_HEADER: usize = 96;

enum Entry {
    Insert { seq: u64, part: String, at: Instant },
    Merge { seq: u64, sources: Vec<String>, result: String, at: Instant },
}

impl Entry {
    fn seq(&self) -> u64 {
        match self {
            Entry::Insert { seq, .. } | Entry::Merge { seq, .. } => *seq,
        }
    }

    fn at(&self) -> Instant {
        match self {
            Entry::Insert { at, .. } | Entry::Merge { at, .. } => *at,
        }
    }
}

struct State {
    active: Vec<Part>,
    merging: bool,
    /// Each replica's parts that a merge replaced, with when.
    outdated: Vec<Vec<(String, Instant)>>,
    /// Deduplication hashes, oldest first, and how many the cleanup has seen.
    hashes: VecDeque<(String, Instant)>,
    hashes_seen: usize,
    /// Log entries still in Keeper, and each replica's log pointer.
    log: VecDeque<u64>,
    pointers: Vec<u64>,
}

pub struct Table {
    path: String,
    servers: Vec<Arc<Server>>,
    queues: Vec<mpsc::UnboundedSender<Entry>>,
    insert_lock: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

impl Table {
    fn replica_path(&self, r: usize) -> String {
        format!("{}/replicas/r{r}", self.path)
    }
}

pub struct Store {
    pub tables: Vec<Arc<Table>>,
    cfg: Cfg,
    stats: Arc<Stats>,
}

fn seq_of(path: &str) -> u64 {
    path.rsplit('-').next().and_then(|s| s.parse().ok()).unwrap_or(0)
}

fn data(n: usize) -> Vec<u8> {
    vec![b'x'; n]
}

impl Store {
    pub async fn open(cfg: Cfg, stats: Arc<Stats>) -> Result<Arc<Store>, String> {
        let addrs: Vec<String> = cfg.endpoints.split(',').map(str::to_string).collect();
        let mut servers = Vec::new();
        for s in 0..cfg.servers {
            servers.push(Server::open(&addrs, s, cfg.session_timeout_ms, stats.clone()).await?);
        }
        let conn = servers[0].conn().await;
        for p in ["/clickhouse/tables"] {
            servers[0].call(&conn, zk::create(p, b"", zk::PERSISTENT)).await.map_err(|e| format!("{p}: {e}"))?;
        }
        let run = format!("/clickhouse/tables/{}", cfg.run);
        servers[0].call(&conn, zk::create(&run, b"", zk::PERSISTENT)).await.map_err(|e| format!("{run}: {e}"))?;
        for t in 0..cfg.tenants {
            servers[0].call(&conn, zk::create(&format!("{run}/{t}"), b"", zk::PERSISTENT)).await.map_err(|e| e.to_string())?;
        }

        let mut tables = Vec::new();
        let mut workers = Vec::new();
        for i in 0..cfg.tables {
            let mut queues = Vec::new();
            let mut receivers = Vec::new();
            for _ in 0..cfg.replicas {
                let (tx, rx) = mpsc::unbounded_channel();
                queues.push(tx);
                receivers.push(rx);
            }
            let table_servers: Vec<Arc<Server>> = (0..cfg.replicas).map(|r| servers[(i + r) % servers.len()].clone()).collect();
            let table = Arc::new(Table {
                path: format!("{run}/{}/t{i}", i % cfg.tenants),
                servers: table_servers,
                queues,
                insert_lock: tokio::sync::Mutex::new(()),
                state: Mutex::new(State {
                    active: Vec::new(),
                    merging: false,
                    outdated: vec![Vec::new(); cfg.replicas],
                    hashes: VecDeque::new(),
                    hashes_seen: 0,
                    log: VecDeque::new(),
                    pointers: vec![0; cfg.replicas],
                }),
            });
            for (r, rx) in receivers.into_iter().enumerate() {
                workers.push((table.clone(), r, rx));
                table.servers[r].replicas.lock().unwrap().push((table.clone(), r));
            }
            tables.push(table);
        }
        let store = Arc::new(Store { tables, cfg, stats });
        store.create_tables().await?;
        for (table, r, rx) in workers {
            let store = store.clone();
            tokio::spawn(async move { store.replicate(table, r, rx).await });
        }
        Ok(store)
    }

    /// Creates each table's nodes and its replicas', as `CREATE TABLE` does, many tables at once.
    async fn create_tables(self: &Arc<Self>) -> Result<(), String> {
        let chunks: Vec<Vec<Arc<Table>>> = self.tables.chunks(64).map(|c| c.to_vec()).collect();
        for chunk in chunks {
            let results = join_all(chunk.iter().map(|table| self.create_table(table.clone()))).await;
            for result in results {
                result?;
            }
        }
        Ok(())
    }

    async fn create_table(&self, table: Arc<Table>) -> Result<(), String> {
        let p = &table.path;
        let server = &table.servers[0];
        let conn = server.conn().await;
        let mut ops = vec![
            zk::create(p, b"", zk::PERSISTENT),
            zk::create(&format!("{p}/metadata"), &data(220), zk::PERSISTENT),
            zk::create(&format!("{p}/columns"), &data(80), zk::PERSISTENT),
        ];
        for child in [
            "log", "block_numbers", "block_numbers/all", "deduplication_hashes", "blocks", "async_blocks", "mutations",
            "nonincrement_block_numbers", "leader_election", "temp", "replicas", "quorum", "quorum/last_part",
            "quorum/failed_parts", "pinned_part_uuids", "alter_partition_version", "table_shared_id", "lost_part_count",
        ] {
            ops.push(zk::create(&format!("{p}/{child}"), b"", zk::PERSISTENT));
        }
        let reply = server.call(&conn, zk::multi(ops)).await.map_err(|e| format!("{p}: {e}"))?;
        if zk::multi_error(&reply) != zk::OK {
            return Err(format!("creating {p}: {}", reply.err));
        }
        for r in 0..self.cfg.replicas {
            let rp = table.replica_path(r);
            let server = &table.servers[r];
            let conn = server.conn().await;
            let mut ops = vec![zk::create(&rp, b"", zk::PERSISTENT), zk::create(&format!("{rp}/host"), HOST, zk::PERSISTENT)];
            for (child, value) in [
                ("log_pointer", &b"0"[..]), ("queue", b""), ("parts", b""), ("flags", b""), ("is_lost", b"0"),
                ("metadata", &[b'x'; 220][..]), ("columns", &[b'x'; 80][..]), ("metadata_version", b"0"),
                ("min_unprocessed_insert_time", b"0"), ("max_processed_insert_time", b"0"), ("mutation_pointer", b""),
                ("creator_info", &[b'x'; 60][..]),
            ] {
                ops.push(zk::create(&format!("{rp}/{child}"), value, zk::PERSISTENT));
            }
            ops.push(zk::create(&format!("{rp}/is_active"), b"", zk::EPHEMERAL));
            let reply = server.call(&conn, zk::multi(ops)).await.map_err(|e| format!("{rp}: {e}"))?;
            if zk::multi_error(&reply) != zk::OK {
                return Err(format!("creating {rp}: {}", reply.err));
            }
        }
        Ok(())
    }

    /// Fills a table with what steady inserts leave: `parts` active parts on every replica, `hashes` deduplication
    /// hashes and `log` log entries.
    pub async fn fill(&self, table: usize, parts: usize, hashes: usize, log: usize) -> Result<(), String> {
        let table = &self.tables[table];
        let p = &table.path;
        let server = &table.servers[0];
        let conn = server.conn().await;
        let now = Instant::now();
        let mut ops = Vec::new();
        let mut names = Vec::new();
        for _ in 0..hashes {
            let h = format!("all_{}_{}", rand_u64(), rand_u64());
            ops.push(zk::create(&format!("{p}/deduplication_hashes/{h}"), &data(9), zk::PERSISTENT));
            names.push((h, now));
        }
        for _ in 0..log {
            ops.push(zk::create(&format!("{p}/log/log-"), &data(LOG_INSERT), zk::SEQUENTIAL));
        }
        let mut seqs = Vec::new();
        for chunk in ops.chunks(100) {
            let reply = server.call(&conn, zk::multi(chunk.to_vec())).await.map_err(|e| e.to_string())?;
            if zk::multi_error(&reply) != zk::OK {
                return Err(format!("filling {p}: {}", reply.err));
            }
            for (_, path) in zk::multi_results(&reply) {
                if let Some(path) = path.filter(|path| path.contains("/log/log-")) {
                    seqs.push(seq_of(&path));
                }
            }
        }
        let mut part_list = Vec::new();
        for b in 0..parts {
            let part = Part { min: b as u64 * 10, max: b as u64 * 10 + 9, level: 1 };
            part_list.push(part);
        }
        for r in 0..self.cfg.replicas {
            let server = &table.servers[r];
            let conn = server.conn().await;
            let ops: Vec<Req> = part_list
                .iter()
                .map(|part| zk::create(&format!("{}/parts/{}", table.replica_path(r), part.name()), &data(PART_HEADER), zk::PERSISTENT))
                .collect();
            for chunk in ops.chunks(100) {
                let reply = server.call(&conn, zk::multi(chunk.to_vec())).await.map_err(|e| e.to_string())?;
                if zk::multi_error(&reply) != zk::OK {
                    return Err(format!("filling parts of {p}: {}", reply.err));
                }
            }
        }
        let mut state = table.state.lock().unwrap();
        state.active = part_list;
        state.hashes = names.into_iter().collect();
        state.hashes_seen = state.hashes.len();
        let last = seqs.last().copied().unwrap_or(0);
        state.log = seqs.into_iter().collect();
        state.pointers = vec![last + 1; self.cfg.replicas];
        Ok(())
    }

    /// One insert as the client sees it: allocate a block number under a deduplication check, then commit the log
    /// entry, the hash and the part. Retries, as a client retrying the insert would, until it lands once.
    pub async fn insert(self: &Arc<Self>, t: usize) -> Result<u32, String> {
        let table = self.tables[t].clone();
        let _serial = table.insert_lock.lock().await;
        let p = table.path.clone();
        let server = table.servers[0].clone();
        let hash = format!("all_{}_{}", rand_u64(), rand_u64());
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            if Instant::now() > deadline {
                return Err(format!("{p}: the insert did not land in 120 s"));
            }
            let conn = server.conn().await;
            match self.insert_once(&server, &conn, &table, &hash).await {
                Ok(Some((seq, part))) => {
                    self.after_insert(&table, seq, part, &hash);
                    return Ok(attempts);
                }
                Ok(None) => return Ok(attempts),
                Err(e) => {
                    self.stats.retries.fetch_add(1, Ordering::Relaxed);
                    if attempts <= 3 || attempts % 200 == 0 {
                        eprintln!("insert into {p}: attempt {attempts} failed with {e}");
                    }
                    if e == zk::CONNECTION_LOSS || e == zk::SESSION_EXPIRED {
                        server.recover(conn.epoch).await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }

    /// Ok(None): an earlier attempt landed, and the deduplication hash says so.
    async fn insert_once(&self, server: &Server, conn: &Conn, table: &Table, hash: &str) -> Result<Option<(u64, String)>, i32> {
        let p = &table.path;
        let bn = format!("{p}/block_numbers/all");
        server.call(conn, zk::exists(&bn, false)).await?;
        let lock = server
            .call(conn, zk::multi(vec![zk::check_not_exists(&format!("{p}/deduplication_hashes/{hash}")), zk::create(&format!("{bn}/block-"), &data(13), zk::EPHEMERAL_SEQUENTIAL)]))
            .await?;
        let err = zk::multi_error(&lock);
        if err != zk::OK {
            // The hash exists: an earlier attempt landed, and the insert deduplicates.
            if zk::multi_results(&lock).first().is_some_and(|(err, _)| *err == zk::NODE_EXISTS) {
                return Ok(None);
            }
            return Err(err);
        }
        let block_path = zk::multi_results(&lock).into_iter().find_map(|(_, path)| path).ok_or(zk::CONNECTION_LOSS)?;
        let block = seq_of(&block_path);
        let part = Part { min: block, max: block, level: 0 }.name();
        let commit = server
            .call(conn, zk::multi(vec![
                zk::create(&format!("{p}/log/log-"), &data(LOG_INSERT), zk::SEQUENTIAL),
                zk::remove(&block_path),
                zk::create(&format!("{p}/deduplication_hashes/{hash}"), &data(9), zk::PERSISTENT),
                zk::create(&format!("{}/parts/{part}", table.replica_path(0)), &data(PART_HEADER), zk::PERSISTENT),
                zk::check(&conn.session_node),
            ]))
            .await?;
        let err = zk::multi_error(&commit);
        if err != zk::OK {
            return Err(err);
        }
        let log_path = zk::multi_results(&commit).into_iter().find_map(|(_, path)| path).ok_or(zk::CONNECTION_LOSS)?;
        Ok(Some((seq_of(&log_path), part)))
    }

    fn after_insert(self: &Arc<Self>, table: &Arc<Table>, seq: u64, part: String, hash: &str) {
        let mut state = table.state.lock().unwrap();
        state.hashes.push_back((hash.to_string(), Instant::now()));
        state.log.push_back(seq);
        let p = Part::parse(&part);
        state.active.push(p);
        let at = Instant::now();
        for q in &table.queues {
            self.stats.backlog.fetch_add(1, Ordering::Relaxed);
            let _ = q.send(Entry::Insert { seq, part: part.clone(), at });
        }
        if state.active.len() >= self.cfg.merge_parts && !state.merging {
            state.merging = true;
            let sources: Vec<Part> = std::mem::take(&mut state.active);
            let result = Part::merged(&sources);
            state.active.push(result.clone());
            let store = self.clone();
            let table = table.clone();
            tokio::spawn(async move { store.merge(table, sources, result).await });
        }
    }

    /// The leader schedules a merge: it checks the block numbers and the sources, then writes the merge's log entry.
    async fn merge(self: Arc<Self>, table: Arc<Table>, sources: Vec<Part>, result: Part) {
        let p = &table.path;
        let server = table.servers[0].clone();
        let r0 = table.replica_path(0);
        let names: Vec<String> = sources.iter().map(Part::name).collect();
        loop {
            let conn = server.conn().await;
            let attempt: Result<u64, i32> = async {
                server.call(&conn, zk::get(&format!("{p}/quorum/status"), false)).await?;
                server.call(&conn, zk::multi_read(vec![zk::list(&format!("{p}/block_numbers/all"), false)])).await?;
                server.call(&conn, zk::get(&format!("{r0}/log_pointer"), false)).await?;
                server.call(&conn, zk::get(&format!("{p}/log"), false)).await?;
                server.call(&conn, zk::list(&format!("{p}/log"), false)).await?;
                server.call(&conn, zk::list(&format!("{p}/mutations"), false)).await?;
                server.call(&conn, zk::get(&format!("{p}/pinned_part_uuids"), false)).await?;
                server.call(&conn, zk::multi_read(names.iter().map(|n| zk::exists(&format!("{r0}/parts/{n}"), false)).collect())).await?;
                let reply = server
                    .call(&conn, zk::multi(vec![zk::create(&format!("{p}/log/log-"), &data(LOG_MERGE), zk::SEQUENTIAL), zk::set(&format!("{p}/log"), b"")]))
                    .await?;
                if zk::multi_error(&reply) != zk::OK {
                    return Err(zk::multi_error(&reply));
                }
                let path = zk::multi_results(&reply).into_iter().find_map(|(_, path)| path).ok_or(zk::CONNECTION_LOSS)?;
                Ok(seq_of(&path))
            }
            .await;
            match attempt {
                Ok(seq) => {
                    let mut state = table.state.lock().unwrap();
                    state.log.push_back(seq);
                    let at = Instant::now();
                    for q in &table.queues {
                        self.stats.backlog.fetch_add(1, Ordering::Relaxed);
                        let _ = q.send(Entry::Merge { seq, sources: names.clone(), result: result.name(), at });
                    }
                    return;
                }
                Err(e) => {
                    self.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
                    if e == zk::CONNECTION_LOSS || e == zk::SESSION_EXPIRED {
                        server.recover(conn.epoch).await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }

    /// One replica's queue: it pulls new log entries into its queue in order, then fetches each inserted part, or
    /// merges, and records the part as its own.
    async fn replicate(self: Arc<Self>, table: Arc<Table>, r: usize, mut rx: mpsc::UnboundedReceiver<Entry>) {
        let server = table.servers[r].clone();
        let p = table.path.clone();
        let rp = table.replica_path(r);
        let mut running = tokio::task::JoinSet::new();
        while let Some(first) = rx.recv().await {
            let mut entries = vec![first];
            while let Ok(more) = rx.try_recv() {
                entries.push(more);
            }
            // Pull the entries into the queue.
            let queue_names: Vec<String> = loop {
                let conn = server.conn().await;
                let pulled: Result<Vec<String>, i32> = async {
                    server.call(&conn, zk::get(&format!("{rp}/log_pointer"), false)).await?;
                    server.call(&conn, zk::get(&format!("{p}/log"), false)).await?;
                    server.call(&conn, zk::list(&format!("{p}/log"), true)).await?;
                    server.call(&conn, zk::list(&format!("{p}/mutations"), false)).await?;
                    server
                        .call(&conn, zk::multi_read(entries.iter().map(|e| zk::get(&format!("{p}/log/log-{:010}", e.seq()), false)).collect()))
                        .await?;
                    let mut ops: Vec<Req> = entries
                        .iter()
                        .map(|e| {
                            let size = if matches!(e, Entry::Merge { .. }) { LOG_MERGE } else { LOG_INSERT };
                            zk::create(&format!("{rp}/queue/queue-"), &data(size), zk::SEQUENTIAL)
                        })
                        .collect();
                    let pointer = entries.last().unwrap().seq() + 1;
                    ops.push(zk::set(&format!("{rp}/log_pointer"), pointer.to_string().as_bytes()));
                    ops.push(zk::set(&format!("{rp}/min_unprocessed_insert_time"), b"1795980000"));
                    ops.push(zk::check(&conn.session_node));
                    let reply = server.call(&conn, zk::multi(ops)).await?;
                    if zk::multi_error(&reply) != zk::OK {
                        return Err(zk::multi_error(&reply));
                    }
                    Ok(zk::multi_results(&reply)
                        .into_iter()
                        .filter_map(|(_, path)| path.map(|path| path.rsplit('/').next().unwrap_or("").to_string()))
                        .collect())
                }
                .await;
                match pulled {
                    Ok(names) => break names,
                    Err(e) => {
                        self.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
                        if e == zk::CONNECTION_LOSS || e == zk::SESSION_EXPIRED {
                            server.recover(conn.epoch).await;
                        } else {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
            };
            {
                let mut state = table.state.lock().unwrap();
                state.pointers[r] = entries.last().unwrap().seq() + 1;
            }
            // Execute the entries in the server's fetch pool, as many at once as it has threads, while the queue
            // pulls the next ones. A merge waits for the entries before it, whose parts it merges.
            for (entry, queue_name) in entries.into_iter().zip(queue_names) {
                if matches!(entry, Entry::Merge { .. }) {
                    while running.join_next().await.is_some() {}
                }
                let store = self.clone();
                let table = table.clone();
                let task = async move {
                    let _permit = table.servers[r].pool.clone().acquire_owned().await;
                    store.execute(&table, r, entry, queue_name).await;
                };
                running.spawn(task);
            }
            while running.try_join_next().is_some() {}
        }
    }

    /// Executes one queue entry: records the fetched or merged part as this replica's, then removes the entry.
    async fn execute(&self, table: &Table, r: usize, entry: Entry, queue_name: String) {
        let server = &table.servers[r];
        let p = &table.path;
        let rp = table.replica_path(r);
        let r0 = table.replica_path(0);
        loop {
            let conn = server.conn().await;
            let done: Result<(), i32> = async {
                match &entry {
                    Entry::Insert { part, .. } if r == 0 => {
                        server.call(&conn, zk::exists(&format!("{rp}/parts/{part}"), false)).await?;
                    }
                    Entry::Insert { part, .. } => {
                        server.call(&conn, zk::list(&format!("{p}/replicas"), false)).await?;
                        server.call(&conn, zk::exists(&format!("{r0}/is_active"), false)).await?;
                        server.call(&conn, zk::list(&format!("{r0}/parts"), false)).await?;
                        server.call(&conn, zk::get(&format!("{r0}/host"), false)).await?;
                        server.call(&conn, zk::list(&format!("{p}/replicas"), false)).await?;
                        server.call(&conn, zk::get(&format!("{r0}/parts/{part}"), false)).await?;
                        let reply = server
                            .call(&conn, zk::multi(vec![zk::create(&format!("{rp}/parts/{part}"), &data(PART_HEADER), zk::PERSISTENT), zk::check(&conn.session_node)]))
                            .await?;
                        if ![zk::OK, zk::NODE_EXISTS].contains(&zk::multi_error(&reply)) {
                            return Err(zk::multi_error(&reply));
                        }
                    }
                    Entry::Merge { result, .. } => {
                        server.call(&conn, zk::list(&format!("{rp}/queue"), false)).await?;
                        server.call(&conn, zk::get(&format!("{rp}/queue/{queue_name}"), false)).await?;
                        server.call(&conn, zk::list(&format!("{p}/replicas"), false)).await?;
                        for q in 0..self.cfg.replicas {
                            server.call(&conn, zk::get(&format!("{}/parts/{result}", table.replica_path(q)), false)).await?;
                        }
                        let reply = server
                            .call(&conn, zk::multi(vec![zk::create(&format!("{rp}/parts/{result}"), &data(PART_HEADER), zk::PERSISTENT), zk::check(&conn.session_node)]))
                            .await?;
                        if ![zk::OK, zk::NODE_EXISTS].contains(&zk::multi_error(&reply)) {
                            return Err(zk::multi_error(&reply));
                        }
                    }
                }
                server.call(&conn, zk::remove(&format!("{rp}/queue/{queue_name}"))).await?;
                if matches!(entry, Entry::Insert { .. }) {
                    server
                        .call(&conn, zk::multi(vec![zk::set(&format!("{rp}/min_unprocessed_insert_time"), b"0"), zk::set(&format!("{rp}/max_processed_insert_time"), b"1795980000")]))
                        .await?;
                }
                Ok(())
            }
            .await;
            match done {
                Ok(()) => break,
                Err(e) => {
                    self.stats.bg_errors.fetch_add(1, Ordering::Relaxed);
                    if e == zk::CONNECTION_LOSS || e == zk::SESSION_EXPIRED {
                        server.recover(conn.epoch).await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        break;
                    }
                }
            }
        }
        self.stats.backlog.fetch_sub(1, Ordering::Relaxed);
        if let Some(lag) = self.stats.lag.lock().unwrap().as_mut() {
            lag.saturating_record(entry.at().elapsed().as_micros().max(1) as u64);
        }
        if let Entry::Merge { sources, .. } = entry {
            let mut state = table.state.lock().unwrap();
            let now = Instant::now();
            state.outdated[r].extend(sources.iter().map(|s| (s.clone(), now)));
            if r == 0 {
                state.merging = false;
            }
        }
    }

    /// One cleanup pass of a table, as `ReplicatedMergeTreeCleanupThread` runs it every `cleanup_delay_period`:
    /// each replica removes its merged-away parts, and the leader trims the log, the deduplication hashes and the
    /// mutations.
    pub async fn cleanup(&self, t: usize) {
        let table = &self.tables[t];
        let p = &table.path;
        let lifetime = Duration::from_secs(self.cfg.lifetime_secs);
        for r in 0..self.cfg.replicas {
            let server = &table.servers[r];
            let conn = server.conn().await;
            let rp = table.replica_path(r);
            let old: Vec<String> = {
                let mut state = table.state.lock().unwrap();
                let (old, keep): (Vec<_>, Vec<_>) = state.outdated[r].drain(..).partition(|(_, at)| at.elapsed() >= lifetime);
                state.outdated[r] = keep;
                old.into_iter().map(|(name, _)| name).collect()
            };
            if old.is_empty() {
                continue;
            }
            let _ = server.call(&conn, zk::multi_read(old.iter().map(|n| zk::exists(&format!("{rp}/parts/{n}"), false)).collect())).await;
            join_all(old.iter().map(|n| server.call(&conn, zk::multi(vec![zk::remove(&format!("{rp}/parts/{n}"))])))).await;
        }

        let server = &table.servers[0];
        let conn = server.conn().await;
        // The log, up to the entry every replica has pulled, keeping `min_replicated_logs_to_keep`.
        let _ = server.call(&conn, zk::list(&format!("{p}/replicas"), false)).await;
        let _ = server.call(&conn, zk::list(&format!("{p}/log"), false)).await;
        for r in 0..self.cfg.replicas {
            let rp = table.replica_path(r);
            let _ = server.call(&conn, zk::get(&format!("{rp}/log_pointer"), false)).await;
            let _ = server.call(&conn, zk::get(&format!("{rp}/is_lost"), false)).await;
        }
        let trimmed: Vec<u64> = {
            let mut state = table.state.lock().unwrap();
            let min_pointer = state.pointers.iter().copied().min().unwrap_or(0);
            let mut out = Vec::new();
            while state.log.len() > 10 && state.log.front().is_some_and(|seq| *seq < min_pointer) {
                out.push(state.log.pop_front().unwrap());
            }
            out
        };
        for chunk in trimmed.chunks(400) {
            let mut ops = vec![zk::check(&format!("{p}/replicas"))];
            ops.extend(chunk.iter().map(|seq| zk::remove(&format!("{p}/log/log-{seq:010}"))));
            let _ = server.call(&conn, zk::multi(ops)).await;
        }
        // Deduplication hashes past the window: stat the new ones, then remove the old ones one by one.
        let _ = server.call(&conn, zk::list(&format!("{p}/deduplication_hashes"), false)).await;
        let (fresh, expired): (Vec<String>, Vec<String>) = {
            let mut state = table.state.lock().unwrap();
            let fresh: Vec<String> = state.hashes.iter().skip(state.hashes_seen).map(|(h, _)| h.clone()).collect();
            let mut expired = Vec::new();
            let window = Duration::from_secs(self.cfg.dedup_window_secs);
            while state.hashes.len() > self.cfg.dedup_window || state.hashes.front().is_some_and(|(_, at)| at.elapsed() > window) {
                expired.push(state.hashes.pop_front().unwrap().0);
            }
            state.hashes_seen = state.hashes.len();
            (fresh, expired)
        };
        join_all(fresh.iter().map(|h| server.call(&conn, zk::exists(&format!("{p}/deduplication_hashes/{h}"), false)))).await;
        join_all(expired.iter().map(|h| server.call(&conn, zk::remove(&format!("{p}/deduplication_hashes/{h}"))))).await;
        let _ = server.call(&conn, zk::list(&format!("{p}/blocks"), false)).await;
        let _ = server.call(&conn, zk::list(&format!("{p}/async_blocks"), false)).await;
        // Mutations.
        let _ = server.call(&conn, zk::list(&format!("{p}/replicas"), false)).await;
        for r in 0..self.cfg.replicas {
            let _ = server.call(&conn, zk::get(&format!("{}/mutation_pointer", table.replica_path(r)), false)).await;
        }
        let _ = server.call(&conn, zk::list(&format!("{p}/mutations"), false)).await;
    }
}
