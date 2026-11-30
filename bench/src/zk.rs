//! A ZooKeeper-protocol client for ClickHouse Keeper. One session pipelines its requests over one connection, as
//! ClickHouse's own client does, and speaks protocol version 0, which Keeper takes from every ZooKeeper client.
//! It sends Keeper's own `CheckNotExists` (501) and `MultiRead` (22), which `ReplicatedMergeTree` uses.
//!
//! Each answer finds its request by `xid`, and a request waits as ClickHouse 26.10's client waits for one
//! (`ZooKeeper::waitForFutureWithProgress`): a session timeout at a time while the session receives anything, up
//! to three session timeouts in all, and then the session ends, failing every request still in it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, oneshot};

pub const CREATE: i32 = 1;
pub const REMOVE: i32 = 2;
pub const EXISTS: i32 = 3;
pub const GET: i32 = 4;
pub const SET: i32 = 5;
pub const PING: i32 = 11;
pub const LIST: i32 = 12;
pub const CHECK: i32 = 13;
pub const MULTI: i32 = 14;
pub const MULTI_READ: i32 = 22;
pub const CHECK_NOT_EXISTS: i32 = 501;

pub const PERSISTENT: i32 = 0;
pub const EPHEMERAL: i32 = 1;
pub const SEQUENTIAL: i32 = 2;
pub const EPHEMERAL_SEQUENTIAL: i32 = 3;

pub const OK: i32 = 0;
/// A connection that failed before its answer came, or a session that never opened.
pub const CONNECTION_LOSS: i32 = -4;
pub const NODE_EXISTS: i32 = -110;
pub const SESSION_EXPIRED: i32 = -112;

const PING_XID: i32 = -2;
const WATCH_XID: i32 = -1;

/// A request: its op number and its serialized body.
#[derive(Clone, Debug)]
pub struct Req {
    pub op: i32,
    pub body: Bytes,
}

impl Req {
    /// Whether Keeper sends it through Raft.
    pub fn is_write(&self) -> bool {
        matches!(self.op, CREATE | REMOVE | SET | MULTI | CHECK)
    }
}

struct Enc(BytesMut);

impl Enc {
    fn new() -> Enc {
        Enc(BytesMut::with_capacity(64))
    }
    fn i32(mut self, v: i32) -> Enc {
        self.0.put_i32(v);
        self
    }
    fn i64(mut self, v: i64) -> Enc {
        self.0.put_i64(v);
        self
    }
    fn bool(mut self, v: bool) -> Enc {
        self.0.put_u8(v as u8);
        self
    }
    fn str(mut self, s: &str) -> Enc {
        self.0.put_i32(s.len() as i32);
        self.0.put_slice(s.as_bytes());
        self
    }
    fn buf(mut self, b: &[u8]) -> Enc {
        self.0.put_i32(b.len() as i32);
        self.0.put_slice(b);
        self
    }
    /// The open ACL ClickHouse sets on every node: world:anyone with every permission.
    fn open_acl(self) -> Enc {
        self.i32(1).i32(31).str("world").str("anyone")
    }
    fn done(self) -> Bytes {
        self.0.freeze()
    }
}

pub fn create(path: &str, data: &[u8], flags: i32) -> Req {
    Req { op: CREATE, body: Enc::new().str(path).buf(data).open_acl().i32(flags).done() }
}

pub fn remove(path: &str) -> Req {
    Req { op: REMOVE, body: Enc::new().str(path).i32(-1).done() }
}

pub fn exists(path: &str, watch: bool) -> Req {
    Req { op: EXISTS, body: Enc::new().str(path).bool(watch).done() }
}

pub fn get(path: &str, watch: bool) -> Req {
    Req { op: GET, body: Enc::new().str(path).bool(watch).done() }
}

pub fn set(path: &str, data: &[u8]) -> Req {
    Req { op: SET, body: Enc::new().str(path).buf(data).i32(-1).done() }
}

pub fn list(path: &str, watch: bool) -> Req {
    Req { op: LIST, body: Enc::new().str(path).bool(watch).done() }
}

pub fn check(path: &str) -> Req {
    Req { op: CHECK, body: Enc::new().str(path).i32(-1).done() }
}

pub fn check_not_exists(path: &str) -> Req {
    Req { op: CHECK_NOT_EXISTS, body: Enc::new().str(path).i32(-1).done() }
}

fn framed(op: i32, ops: Vec<Req>) -> Req {
    let mut enc = Enc::new();
    for req in ops {
        enc = enc.i32(req.op).bool(false).i32(-1);
        enc.0.put_slice(&req.body);
    }
    Req { op, body: enc.i32(-1).bool(true).i32(-1).done() }
}

pub fn multi(ops: Vec<Req>) -> Req {
    framed(MULTI, ops)
}

pub fn multi_read(ops: Vec<Req>) -> Req {
    framed(MULTI_READ, ops)
}

/// The path a request names first, for logs.
fn request_path(req: &Req) -> String {
    let mut b = req.body.clone();
    if req.op == MULTI || req.op == MULTI_READ {
        if b.remaining() < 13 {
            return String::new();
        }
        b.advance(9);
    }
    if b.remaining() < 4 {
        return String::new();
    }
    let n = b.get_i32();
    if n <= 0 || n as usize > b.remaining() {
        return String::new();
    }
    String::from_utf8_lossy(&b.split_to(n as usize)).into_owned()
}

/// An answer: its error and its body.
#[derive(Debug)]
pub struct Reply {
    pub err: i32,
    pub body: Bytes,
}

fn get_str(b: &mut Bytes) -> String {
    let n = b.get_i32();
    if n <= 0 {
        return String::new();
    }
    String::from_utf8_lossy(&b.split_to(n as usize)).into_owned()
}

/// A `Multi`'s error: Keeper answers a failed `Multi` with no error in its header and each op's error in the
/// body, the failing op's first and `ZRUNTIMEINCONSISTENCY` (-2) for the rest.
pub fn multi_error(reply: &Reply) -> i32 {
    if reply.err != OK {
        return reply.err;
    }
    let results = multi_results(reply);
    results
        .iter()
        .map(|(err, _)| *err)
        .find(|err| *err != OK && *err != -2)
        .or_else(|| results.iter().map(|(err, _)| *err).find(|err| *err != OK))
        .unwrap_or(OK)
}

/// Each op's result in a `Multi`'s answer: its error, and the path a `Create` made.
pub fn multi_results(reply: &Reply) -> Vec<(i32, Option<String>)> {
    let mut b = reply.body.clone();
    let mut out = Vec::new();
    while b.remaining() >= 9 {
        let op = b.get_i32();
        let done = b.get_u8() != 0;
        let err = b.get_i32();
        if done {
            break;
        }
        match op {
            -1 => out.push((b.get_i32(), None)),
            CREATE => out.push((err, Some(get_str(&mut b)))),
            SET => {
                b.advance(68);
                out.push((err, None));
            }
            _ => out.push((err, None)),
        }
    }
    out
}

type Answer = oneshot::Sender<Result<Reply, i32>>;

struct Outgoing {
    op: i32,
    body: Bytes,
    answer: Option<Answer>,
}

/// One Keeper session over one connection.
pub struct Session {
    tx: mpsc::UnboundedSender<Outgoing>,
    lost: Arc<AtomicBool>,
    /// Ends the reader, which fails every request still waiting.
    end: Arc<Notify>,
    /// When the session last received anything, answers and heartbeats alike, in ms since `clock_base`.
    last_received: Arc<AtomicU64>,
    timeout: Duration,
    addr: String,
}

fn clock_base() -> Instant {
    static BASE: OnceLock<Instant> = OnceLock::new();
    *BASE.get_or_init(Instant::now)
}

fn now_ms() -> u64 {
    clock_base().elapsed().as_millis() as u64
}

impl Session {
    /// Opens a session on the server at `addr`, which must be serving. A server that cannot take sessions yet,
    /// such as one without a leader, answers with no session.
    pub async fn connect(addr: &str, timeout_ms: i32) -> Result<Session, String> {
        let stream = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
            .await
            .map_err(|_| format!("{addr}: connect timed out"))?
            .map_err(|e| format!("{addr}: {e}"))?;
        stream.set_nodelay(true).ok();
        let (mut rd, wr) = stream.into_split();
        let mut wr = BufWriter::with_capacity(256 * 1024, wr);
        let hello = Enc::new().i32(44).i32(0).i64(0).i32(timeout_ms).i64(0).buf(&[0u8; 16]).done();
        wr.write_all(&hello).await.map_err(|e| format!("{addr}: {e}"))?;
        wr.flush().await.map_err(|e| format!("{addr}: {e}"))?;
        let mut head = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(10), rd.read_exact(&mut head))
            .await
            .map_err(|_| format!("{addr}: handshake timed out"))?
            .map_err(|e| format!("{addr}: {e}"))?;
        let mut body = vec![0u8; i32::from_be_bytes(head) as usize];
        rd.read_exact(&mut body).await.map_err(|e| format!("{addr}: {e}"))?;
        let mut b = Bytes::from(body);
        let _protocol = b.get_i32();
        let timeout = b.get_i32();
        let id = b.get_i64();
        if id == 0 || timeout == 0 {
            return Err(format!("{addr}: refused the session"));
        }

        let inflight: Arc<Mutex<HashMap<i32, Answer>>> = Arc::new(Mutex::new(HashMap::new()));
        let lost = Arc::new(AtomicBool::new(false));
        let end = Arc::new(Notify::new());
        let last_received = Arc::new(AtomicU64::new(now_ms()));
        let (tx, mut rx) = mpsc::unbounded_channel::<Outgoing>();

        // Writes requests in the order they come, numbering each, and records who waits for its answer.
        let writer_inflight = inflight.clone();
        let writer_lost = lost.clone();
        tokio::spawn(async move {
            let mut xid: i32 = 0;
            let mut frame = BytesMut::with_capacity(64 * 1024);
            while let Some(first) = rx.recv().await {
                let mut next = Some(first);
                while let Some(out) = next {
                    let this_xid = if out.op == PING {
                        PING_XID
                    } else {
                        xid = xid.wrapping_add(1).max(1);
                        xid
                    };
                    if let Some(answer) = out.answer {
                        if writer_lost.load(Ordering::Relaxed) {
                            let _ = answer.send(Err(CONNECTION_LOSS));
                            next = rx.try_recv().ok();
                            continue;
                        }
                        writer_inflight.lock().unwrap().insert(this_xid, answer);
                    }
                    frame.put_i32(8 + out.body.len() as i32);
                    frame.put_i32(this_xid);
                    frame.put_i32(out.op);
                    frame.put_slice(&out.body);
                    next = rx.try_recv().ok();
                    if frame.len() > 128 * 1024 {
                        break;
                    }
                }
                if wr.write_all(&frame).await.is_err() || wr.flush().await.is_err() {
                    writer_lost.store(true, Ordering::Relaxed);
                }
                frame.clear();
            }
        });

        // Reads answers and hands each to the request with its `xid`.
        let reader_inflight = inflight.clone();
        let reader_lost = lost.clone();
        let reader_end = end.clone();
        let reader_received = last_received.clone();
        tokio::spawn(async move {
            let read = async {
                let mut head = [0u8; 4];
                loop {
                    if rd.read_exact(&mut head).await.is_err() {
                        return;
                    }
                    let n = i32::from_be_bytes(head) as usize;
                    let mut body = vec![0u8; n];
                    if rd.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    reader_received.store(now_ms(), Ordering::Relaxed);
                    let mut b = Bytes::from(body);
                    let xid = b.get_i32();
                    let _zxid = b.get_i64();
                    let err = b.get_i32();
                    if xid == PING_XID || xid == WATCH_XID {
                        continue;
                    }
                    let answer = reader_inflight.lock().unwrap().remove(&xid);
                    if let Some(answer) = answer {
                        let _ = answer.send(Ok(Reply { err, body: b }));
                    }
                }
            };
            tokio::select! {
                _ = read => {}
                _ = reader_end.notified() => {}
            }
            reader_lost.store(true, Ordering::Relaxed);
            for (_, answer) in reader_inflight.lock().unwrap().drain() {
                let _ = answer.send(Err(CONNECTION_LOSS));
            }
        });

        // Keeps the session alive while it idles.
        let ping_tx = tx.clone();
        let ping_lost = lost.clone();
        let every = Duration::from_millis((timeout / 3).max(100) as u64);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                if ping_lost.load(Ordering::Relaxed)
                    || ping_tx.send(Outgoing { op: PING, body: Bytes::new(), answer: None }).is_err()
                {
                    break;
                }
            }
        });

        let timeout = Duration::from_millis(timeout_ms.max(1) as u64);
        Ok(Session { tx, lost, end, last_received, timeout, addr: addr.to_string() })
    }

    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// Sends a request and waits for its answer, as ClickHouse's client waits. A lost connection, or a request
    /// that waited past its time, answers `CONNECTION_LOSS`; the latter also ends the session.
    pub async fn call(&self, req: Req) -> Result<Reply, i32> {
        let (answer, mut rx) = oneshot::channel();
        if self.is_lost() {
            return Err(CONNECTION_LOSS);
        }
        let op = req.op;
        let path = request_path(&req);
        self.tx
            .send(Outgoing { op, body: req.body, answer: Some(answer) })
            .map_err(|_| CONNECTION_LOSS)?;
        let began = Instant::now();
        let hard_deadline = began + 3 * self.timeout;
        let result = loop {
            let seen = self.last_received.load(Ordering::Relaxed);
            match tokio::time::timeout(self.timeout, &mut rx).await {
                Ok(answer) => break answer.unwrap_or(Err(CONNECTION_LOSS)),
                Err(_) => {
                    if Instant::now() >= hard_deadline || self.last_received.load(Ordering::Relaxed) <= seen {
                        self.abandon();
                        break Err(CONNECTION_LOSS);
                    }
                }
            }
        };
        let waited = began.elapsed();
        if waited > Duration::from_secs(2) {
            eprintln!("slow keeper request: op {op} {path} on {} took {:.1} s: {}", self.addr, waited.as_secs_f64(),
                      match &result { Ok(r) => format!("answered {}", r.err), Err(e) => format!("failed {e}") });
        }
        result
    }

    /// Ends the session's connection and fails every request still waiting, as ClickHouse's `finalize` does.
    pub fn abandon(&self) {
        self.lost.store(true, Ordering::Relaxed);
        self.end.notify_one();
    }
}
