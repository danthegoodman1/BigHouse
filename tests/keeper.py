#!/usr/bin/env python3
"""Benchmarks ClickHouse Keeper against InodeDB on FoundationDB, each serving ClickHouse's metadata.

Each store gets the requests a ClickHouse table sends it, at the shapes ClickHouse itself sends:

- Keeper takes `ReplicatedMergeTree`'s requests, as `system.zookeeper_log` records them on ClickHouse 26.10: an
  insert's block number, deduplication hash, log entry and part, each other replica's queue entry and part, and the
  cleanup that trims the log and the deduplication hashes.
- InodeDB takes the `inodedb` disk's: one batch per insert, holding the part's directory and its 11 inline files,
  the rename to the part's final name, and, for shared writers, the table's block number and deduplication token.

`bench/` holds the load generator, which speaks Keeper's protocol and InodeDB's gRPC API. This script starts the
stores, runs each scenario on both, and prints Markdown tables:

- Keeper: three `clickhouse-keeper` 26.10.2.103 servers from the official release, with the release's default
  settings: every write syncs its log on a quorum before it answers.
- FoundationDB 7.3.79 with triple replication on the `ssd-2` engine, one process per role and three zones; InodeDB
  writes through a writer and keeps a standby.

    python3 tests/keeper.py up                # start both stores, leaving them running
    python3 tests/keeper.py down [--wipe]     # stop both, and with --wipe delete their data
    python3 tests/keeper.py SCENARIO...       # inserts, tail, noisy, failover or tenants (KEEPER.md describes each)
    python3 tests/keeper.py all               # every scenario, each on fresh stores
    python3 tests/keeper.py report            # the tables again, from the saved results

Results go to .dev/keeper-bench/results/<scenario>.json. Downloads and builds go to build/keeper-bench/.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BUILD = ROOT / "build/keeper-bench"
STATE = Path(os.environ.get("BIGHOUSE_KEEPER_BENCH_DIR", ROOT / ".dev/keeper-bench"))
RESULTS = STATE / "results"

KEEPER_VERSION = "26.10.2.103"
FDB_VERSION = "7.3.79"
KEEPER_BIN = BUILD / f"ck/clickhouse-keeper-{KEEPER_VERSION}/usr/bin/clickhouse-keeper"
FDB_DIR = BUILD / "fdb"
FDBSERVER = FDB_DIR / "usr/sbin/fdbserver"
FDBCLI = FDB_DIR / "usr/bin/fdbcli"
FDB_LIB = FDB_DIR / "usr/lib"
INODEDB_TARGET = BUILD / "target"
INODEDB_BIN = INODEDB_TARGET / "release/inodedb"
BENCH_TARGET = BUILD / "bench-target"
BENCH_BIN = BENCH_TARGET / "release/metabench"

KEEPER_NODES = (1, 2, 3)
KEEPER_CLIENT_PORT = 29180  # + node id
KEEPER_RAFT_PORT = 29233  # + node id
# One process per role, across three zones, so triple replication keeps one copy of each log and each shard per zone.
# The three logs are the coordinators.
FDB_PROCESSES = (
    (4600, "log", 1), (4601, "log", 2), (4602, "log", 3),
    (4603, "storage", 1), (4604, "storage", 2), (4605, "storage", 3),
    (4606, "cluster_controller", 1), (4607, "master", 2), (4608, "commit_proxy", 3),
    (4609, "grv_proxy", 1), (4610, "resolution", 2), (4611, "ratekeeper", 3), (4612, "data_distributor", 1),
)
INODEDB_PORTS = {"writer": 7270, "standby": 7271}


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


# --- Binaries -------------------------------------------------------------------------------------------------


def download(url: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        log(f"downloading {url}")
        with urllib.request.urlopen(url) as response, open(path.with_suffix(".part"), "wb") as out:
            shutil.copyfileobj(response, out)
        path.with_suffix(".part").rename(path)


def ensure_binaries() -> None:
    """The official Keeper and FoundationDB releases, InodeDB's server built with FoundationDB, and the load generator."""
    if not KEEPER_BIN.exists():
        base = f"https://github.com/ClickHouse/ClickHouse/releases/download/v{KEEPER_VERSION}-stable"
        name = f"clickhouse-keeper-{KEEPER_VERSION}-amd64.tgz"
        download(f"{base}/{name}", BUILD / "dl" / name)
        download(f"{base}/{name}.sha512", BUILD / "dl" / f"{name}.sha512")
        want = (BUILD / "dl" / f"{name}.sha512").read_text().split()[0]
        if hashlib.sha512((BUILD / "dl" / name).read_bytes()).hexdigest() != want:
            raise RuntimeError(f"{name} does not match its published SHA-512")
        (BUILD / "ck").mkdir(parents=True, exist_ok=True)
        subprocess.run(["tar", "-xzf", str(BUILD / "dl" / name), "-C", str(BUILD / "ck")], check=True)
    if not FDBSERVER.exists():
        base = f"https://github.com/apple/foundationdb/releases/download/{FDB_VERSION}"
        for package in ("clients", "server"):
            deb = BUILD / "dl" / f"{package}.deb"
            download(f"{base}/foundationdb-{package}_{FDB_VERSION}-1_amd64.deb", deb)
            subprocess.run(["dpkg-deb", "-x", str(deb), str(FDB_DIR)], check=True)
    # InodeDB builds in its own directory, whose `.cargo/config.toml` applies, into a target of this benchmark's own,
    # so `inodedb/target/release` keeps the SQLite-only build that `scripts/dev-up` runs.
    flags = f"-L {FDB_LIB} -C link-arg=-Wl,-rpath,{FDB_LIB}"
    subprocess.run(["cargo", "build", "-q", "--release", "-p", "inodedb-server", "--features", "fdb"],
                   cwd=ROOT / "inodedb", env={**os.environ, "CARGO_TARGET_DIR": str(INODEDB_TARGET), "RUSTFLAGS": flags},
                   check=True)
    subprocess.run(["cargo", "build", "-q", "--release", "--manifest-path", str(ROOT / "bench/Cargo.toml")],
                   env={**os.environ, "CARGO_TARGET_DIR": str(BENCH_TARGET)}, check=True)


# --- Processes ------------------------------------------------------------------------------------------------


def spawn(name: str, argv: list[str], cwd: Path, env: dict[str, str] | None = None) -> int:
    """Starts a daemon in its own session, recording its pid in <STATE>/pids/<name>."""
    (STATE / "pids").mkdir(parents=True, exist_ok=True)
    cwd.mkdir(parents=True, exist_ok=True)
    process = subprocess.Popen(argv, cwd=cwd, stdout=open(cwd / "stdout.log", "ab"), stderr=subprocess.STDOUT,
                               start_new_session=True, env={**os.environ, **(env or {})})
    (STATE / "pids" / name).write_text(f"{process.pid}\n")
    return process.pid


def pid_of(name: str) -> int | None:
    path = STATE / "pids" / name
    if not path.exists():
        return None
    pid = int(path.read_text())
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    return pid


def stop(name: str, sig: int = signal.SIGTERM, timeout: float = 60) -> None:
    pid = pid_of(name)
    if pid is None:
        return
    os.kill(pid, sig)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        try:
            os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            pass
        time.sleep(0.05)
    else:
        os.kill(pid, signal.SIGKILL)
    (STATE / "pids" / name).unlink(missing_ok=True)


def rss_bytes(name: str) -> int:
    """The resident memory of a running daemon."""
    pid = pid_of(name)
    if pid is None:
        return 0
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    return 0


def du_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file()) if path.exists() else 0


def wait_port(port: int, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"nothing listens on {port} after {timeout} s")


# --- Keeper ---------------------------------------------------------------------------------------------------


def keeper_dir(node: int) -> Path:
    return STATE / f"keeper/{node}"


def keeper_config(node: int, settings: dict[str, object]) -> str:
    d = keeper_dir(node)
    servers = "".join(f"<server><id>{n}</id><hostname>127.0.0.1</hostname><port>{KEEPER_RAFT_PORT + n}</port></server>"
                      for n in KEEPER_NODES)
    # The release's keeper_config.xml, with its paths and ports moved here and its log level lowered from trace.
    coordination = {"operation_timeout_ms": 10000, "min_session_timeout_ms": 10000, "session_timeout_ms": 100000,
                    "raft_logs_level": "warning", "compress_logs": "false", **settings}
    coordination_xml = "".join(f"<{k}>{v}</{k}>" for k, v in coordination.items())
    return f"""<clickhouse>
    <logger><level>information</level><log>{d}/log/keeper.log</log><errorlog>{d}/log/keeper.err.log</errorlog><size>1000M</size><count>3</count></logger>
    <listen_host>127.0.0.1</listen_host>
    <max_connections>4096</max_connections>
    <path>{d}/</path>
    <keeper_server>
        <tcp_port>{KEEPER_CLIENT_PORT + node}</tcp_port>
        <server_id>{node}</server_id>
        <log_storage_path>{d}/coordination/logs</log_storage_path>
        <snapshot_storage_path>{d}/coordination/snapshots</snapshot_storage_path>
        <data_storage_path>{d}/coordination/data</data_storage_path>
        <coordination_settings>{coordination_xml}</coordination_settings>
        <raft_configuration>{servers}</raft_configuration>
    </keeper_server>
</clickhouse>
"""


def keeper_start(node: int, settings: dict[str, object] | None = None) -> None:
    d = keeper_dir(node)
    (d / "log").mkdir(parents=True, exist_ok=True)
    (d / "config.xml").write_text(keeper_config(node, settings or {}))
    spawn(f"keeper-{node}", [str(KEEPER_BIN), "--config-file", str(d / "config.xml")], d)


def four_letter(port: int, command: str, timeout: float = 5) -> str:
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall(command.encode())
        out = b""
        while chunk := s.recv(65536):
            out += chunk
    return out.decode()


def keeper_mntr(node: int) -> dict[str, str]:
    out = four_letter(KEEPER_CLIENT_PORT + node, "mntr")
    return dict(line.split("\t", 1) for line in out.splitlines() if "\t" in line)


def keeper_leader(timeout: float = 120) -> int:
    """The node that leads, once one does and every running node answers."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leader = None
        try:
            for node in KEEPER_NODES:
                if pid_of(f"keeper-{node}") is None:
                    continue
                state = keeper_mntr(node).get("zk_server_state")
                if state == "leader":
                    leader = node
                elif state not in ("follower", "observer"):
                    raise OSError(state)
            if leader is not None:
                return leader
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError("Keeper elected no leader")


def keeper_up(settings: dict[str, object] | None = None) -> None:
    for node in KEEPER_NODES:
        if pid_of(f"keeper-{node}") is None:
            keeper_start(node, settings)
    log(f"Keeper up, leader {keeper_leader()}")


def keeper_down() -> None:
    for node in KEEPER_NODES:
        stop(f"keeper-{node}")


def keeper_endpoints() -> str:
    return ",".join(f"127.0.0.1:{KEEPER_CLIENT_PORT + n}" for n in KEEPER_NODES)


# --- FoundationDB ---------------------------------------------------------------------------------------------

FDB_CLUSTER = STATE / "fdb/fdb.cluster"


def fdbcli(command: str, timeout: int = 30) -> str:
    result = subprocess.run([str(FDBCLI), "-C", str(FDB_CLUSTER), "--exec", command, "--timeout", str(timeout)],
                            capture_output=True, text=True, env={**os.environ, "LD_LIBRARY_PATH": str(FDB_LIB)})
    return result.stdout + result.stderr


def fdb_status() -> dict:
    return json.loads(fdbcli("status json"))


def fdb_start(port: int, role: str, zone: int) -> None:
    d = STATE / f"fdb/{port}"
    (d / "log").mkdir(parents=True, exist_ok=True)
    spawn(f"fdb-{port}", [
        str(FDBSERVER), "--cluster-file", str(FDB_CLUSTER), "--public-address", f"127.0.0.1:{port}",
        "--listen-address", "public", "--datadir", str(d / "data"), "--logdir", str(d / "log"), "--class", role,
        "--locality-zoneid", f"z{zone}", "--locality-machineid", f"z{zone}", "--maxlogssize", "100MiB",
    ], d)


def fdb_up() -> None:
    fresh = not FDB_CLUSTER.exists()
    FDB_CLUSTER.parent.mkdir(parents=True, exist_ok=True)
    if fresh:
        coordinators = ",".join(f"127.0.0.1:{p}" for p, role, _ in FDB_PROCESSES if role == "log")
        FDB_CLUSTER.write_text(f"bench:bench@{coordinators}\n")
    for port, role, zone in FDB_PROCESSES:
        if pid_of(f"fdb-{port}") is None:
            fdb_start(port, role, zone)
    if fresh:
        out = fdbcli("configure new triple ssd-2 logs=3 commit_proxies=1 grv_proxies=1 resolvers=1", timeout=60)
        if "Database created" not in out:
            raise RuntimeError(f"FoundationDB refused its configuration: {out}")
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            status = fdb_status()["cluster"]
            if status.get("database_available") and status["data"]["state"]["healthy"]:
                held = {r["role"] for p in status["processes"].values() for r in p["roles"]}
                if {"log", "storage", "commit_proxy", "grv_proxy", "resolver", "master"} <= held:
                    log("FoundationDB up, triple replication across 3 zones")
                    return
        except (ValueError, KeyError):
            pass
        time.sleep(0.5)
    raise RuntimeError(f"FoundationDB did not become healthy:\n{fdbcli('status')}")


def fdb_down() -> None:
    for port, _, _ in FDB_PROCESSES:
        stop(f"fdb-{port}")


# --- InodeDB --------------------------------------------------------------------------------------------------


def inodedb_dir(name: str) -> Path:
    return STATE / f"inodedb/{name}"


def inodedb_endpoint(name: str) -> str:
    return f"http://127.0.0.1:{INODEDB_PORTS[name]}"


def inodedb_key() -> str:
    return (STATE / "inodedb/admin.key").read_text().strip()


def inodedb_start(name: str, writer: dict[str, object] | None = None) -> None:
    d = inodedb_dir(name)
    d.mkdir(parents=True, exist_ok=True)
    writer_toml = "".join(f"{k} = {v}\n" for k, v in (writer or {}).items())
    (d / "inodedb.toml").write_text(f"""listen = "127.0.0.1:{INODEDB_PORTS[name]}"
shallow_idle = false

[storage]
backend = "fdb"
prefix = "bench"
cluster_file = "{FDB_CLUSTER}"

[writer]
{writer_toml}""")
    spawn(f"inodedb-{name}", [str(INODEDB_BIN), "--config", str(d / "inodedb.toml"), "--init-key", str(STATE / "inodedb/admin.key")], d)
    wait_port(INODEDB_PORTS[name])


def inodedb_up(writer: dict[str, object] | None = None) -> None:
    """A writer, and a standby that takes over once the writer's lease lapses."""
    if pid_of("inodedb-writer") is None:
        inodedb_start("writer", writer)
        deadline = time.monotonic() + 30
        while not (STATE / "inodedb/admin.key").exists() or not (STATE / "inodedb/admin.key").read_text().strip():
            if time.monotonic() > deadline:
                raise RuntimeError("InodeDB wrote no admin key")
            time.sleep(0.05)
    if pid_of("inodedb-standby") is None:
        inodedb_start("standby", writer)
    log("InodeDB up, a writer and a standby on FoundationDB")


def inodedb_down() -> None:
    for name in ("standby", "writer"):
        stop(f"inodedb-{name}")


def inodedb_endpoints() -> str:
    """The standby first: the client follows its `NotWriter` to the writer, and returns to it when the writer fails."""
    return f"{inodedb_endpoint('standby')},{inodedb_endpoint('writer')}"


# --- The stack ------------------------------------------------------------------------------------------------


def up(keeper_settings: dict[str, object] | None = None, writer: dict[str, object] | None = None) -> None:
    ensure_binaries()
    keeper_up(keeper_settings)
    fdb_up()
    inodedb_up(writer)


def down(wipe: bool = False) -> None:
    inodedb_down()
    fdb_down()
    keeper_down()
    if wipe:
        for sub in ("keeper", "fdb", "inodedb", "pids"):
            shutil.rmtree(STATE / sub, ignore_errors=True)


def fresh(writer: dict[str, object] | None = None) -> None:
    """Both stores from nothing, so one scenario's state never reaches the next."""
    down(wipe=True)
    up(writer=writer)


# --- The load generator ---------------------------------------------------------------------------------------

# Each store as the load generator names it: its kind, and the options it always takes.
STORES = {
    "keeper": ("keeper", ["--replicas", "2"]),
    "keeper_r1": ("keeper", ["--replicas", "1"]),
    "inodedb": ("inodedb", []),
    "inodedb_blobs": ("inodedb", ["--blobs"]),
}
NAMES = {
    "keeper": "Keeper, 2 replicas",
    "keeper_r1": "Keeper, 1 replica",
    "inodedb": "InodeDB on FoundationDB",
    "inodedb_blobs": "InodeDB on FoundationDB, no inline files",
}


class Bench:
    """One run of the load generator. Its stdout carries one JSON event a line: ready, started, done."""

    def __init__(self, store: str, run: str, pause: bool = False, **options: object) -> None:
        kind, extra = STORES[store]
        endpoints = keeper_endpoints() if kind == "keeper" else inodedb_endpoint("standby")
        argv = [str(BENCH_BIN), kind, "--endpoints", endpoints, "--run", run, *extra]
        if kind == "inodedb":
            argv += ["--key", inodedb_key()]
        for name, value in options.items():
            argv += [f"--{name.replace('_', '-')}", str(value)]
        if pause:
            argv.append("--pause")
        RESULTS.mkdir(parents=True, exist_ok=True)
        self.store = store
        self.stderr = RESULTS / f"{run}.stderr"
        log(f"{NAMES[store]}: {' '.join(a for a in argv[2:] if not a.startswith(('http', '127.')) and len(a) < 40)}")
        self.process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=open(self.stderr, "w"), text=True)

    started_at: float | None = None

    def event(self, name: str) -> dict:
        for line in self.process.stdout:
            if line.startswith("{"):
                event = json.loads(line)
                if event.get("event") == "started":
                    self.started_at = time.monotonic()
                if event.get("event") == name:
                    return event
        raise RuntimeError(f"the load generator ended before {name}; see {self.stderr}")

    def go(self) -> None:
        self.process.stdin.write("\n")
        self.process.stdin.flush()

    def result(self) -> dict:
        done = self.event("done")
        self.process.wait()
        done["store"] = self.store
        return done


def fdb_settle(timeout: float = 900) -> None:
    """Waits until FoundationDB's storage servers have made durable what they took, so a run starts unthrottled."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            qos = fdb_status()["cluster"]["qos"]
            if qos["worst_queue_bytes_storage_server"] < 64e6 and qos["performance_limited_by"]["name"] == "workload":
                return
        except (ValueError, KeyError):
            pass
        time.sleep(1)
    raise RuntimeError("FoundationDB's storage queues did not drain")


def settle(store: str) -> None:
    if store.startswith("inodedb"):
        fdb_settle()
    time.sleep(2)


def save(scenario: str, data: object) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / f"{scenario}.json").write_text(json.dumps(data, indent=1))


def per_insert(result: dict, key: str) -> float:
    return result["requests"][key] / max(result["quiet"]["inserts"], 1)


def latency_row(result: dict, part: str = "quiet") -> list[str]:
    q = result[part]
    lat = q["latency_ms"]
    return [f"{q['rate']:,.0f}", f"{lat['p50']:.1f}", f"{lat['p99']:.1f}", f"{lat['p999']:.1f}", f"{lat['max']:.1f}"]


def table(header: list[str], rows: list[list[str]]) -> str:
    align = ["---"] + ["--:"] * (len(header) - 1)
    lines = ["| " + " | ".join(header) + " |", "| " + " | ".join(align) + " |"]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines)


def median_result(results: list[dict]) -> dict:
    """The run whose insert rate is the median of the rounds'."""
    ordered = sorted(results, key=lambda r: r["quiet"]["rate"])
    return ordered[len(ordered) // 2]


# --- Scenarios ------------------------------------------------------------------------------------------------


def scenario_inserts(rounds: int = 3, duration: int = 20) -> str:
    """Closed loops of 1, 16 and 64 writers, each inserting into its own table one insert after another."""
    fresh()
    stores = ["keeper_r1", "keeper", "inodedb", "inodedb_blobs"]
    runs: dict[tuple[str, int], list[dict]] = {}
    for round_ in range(rounds):
        for writers in (1, 16, 64):
            order = stores[round_ % len(stores):] + stores[:round_ % len(stores)]
            for store in order:
                settle(store)
                result = Bench(store, f"inserts-{round_}-{writers}-{store}", tables=writers, writers=writers,
                               warmup=5, duration=duration).result()
                runs.setdefault((store, writers), []).append(result)
                save("inserts", {f"{s}/{w}": r for (s, w), r in runs.items()})
    return render_inserts({f"{s}/{w}": r for (s, w), r in runs.items()})


def replication_cells(result: dict) -> list[str]:
    """Keeper's replication: the median and p99 lag from a log entry to every replica's part, and the entries a
    replica had yet to execute when the run ended."""
    rep = result.get("replication")
    if not rep:
        return ["", "", ""]
    return [f"{rep['lag_ms']['p50']:,.0f}", f"{rep['lag_ms']['p99']:,.0f}", f"{rep['backlog']:,}"]


def render_inserts(data: dict[str, list[dict]]) -> str:
    """Each measure's median over the rounds, and the longest insert of any round."""
    def med(runs: list[dict], get) -> float:
        return statistics.median(get(r) for r in runs)

    rows = []
    for writers in (1, 16, 64):
        for store in ("keeper_r1", "keeper", "inodedb", "inodedb_blobs"):
            runs = data.get(f"{store}/{writers}")
            if not runs:
                continue
            lat = lambda q: (lambda r: r["quiet"]["latency_ms"][q])
            row = [f"{NAMES[store]}, {writers} writer{'s' if writers > 1 else ''}", f"{med(runs, lambda r: r['quiet']['rate']):,.0f}",
                   f"{med(runs, lat('p50')):.1f}", f"{med(runs, lat('p99')):.1f}", f"{med(runs, lat('p999')):.1f}",
                   f"{max(r['quiet']['latency_ms']['max'] for r in runs):,.1f}",
                   f"{med(runs, lambda r: per_insert(r, 'writes')):.2f}"]
            if runs[0].get("replication"):
                row += [f"{med(runs, lambda r: r['replication']['lag_ms']['p50']):,.0f}",
                        f"{med(runs, lambda r: r['replication']['lag_ms']['p99']):,.0f}",
                        f"{med(runs, lambda r: r['replication']['backlog']):,.0f}"]
            else:
                row += ["", "", ""]
            rows.append(row)
    return table(["Store", "Inserts/s", "p50 ms", "p99 ms", "p99.9 ms", "Longest ms", "Writes per insert",
                  "Replication lag p50 ms", "p99 ms", "Entries behind at the end"], rows)


def scenario_tail(rate: int = 200, tables: int = 200, duration: int = 600) -> str:
    """An open loop: `rate` inserts a second over `tables` tables for `duration` seconds, each timed from when it was due."""
    out = {}
    for store in ("keeper", "inodedb"):
        fresh()
        settle(store)
        watch = SnapshotWatch()
        if store == "keeper":
            watch.start()
        bench = Bench(store, f"tail-{store}", tables=tables, rate=rate, warmup=10, duration=duration)
        result = bench.result()
        result["keeper_snapshots"] = watch.since(bench.started_at)
        out[store] = result
        save("tail", out)
    return render_tail(out)


def render_tail(data: dict[str, dict]) -> str:
    rows = []
    for store, result in data.items():
        lat = result["quiet"]["latency_ms"]
        series = result["quiet"]["series"]
        rows.append([NAMES[store], f"{result['quiet']['inserts']:,}", f"{lat['p50']:.1f}", f"{lat['p99']:.1f}",
                     f"{lat['p999']:.1f}", f"{lat['p9999']:.1f}", f"{lat['max']:.1f}",
                     str(sum(1 for s in series if s["max"] > 100)), f"{per_insert(result, 'writes'):.2f}",
                     f"{per_insert(result, 'reads'):.2f}", *replication_cells(result)[:2]])
    return table(["Store", "Inserts", "p50 ms", "p99 ms", "p99.9 ms", "p99.99 ms", "max ms",
                  "Seconds with an insert over 100 ms", "Writes per insert", "Reads per insert",
                  "Replication lag p50 ms", "p99 ms"], rows)


def keeper_lgif(node: int) -> dict[str, int]:
    out = four_letter(KEEPER_CLIENT_PORT + node, "lgif")
    return {k: int(v) for k, v in (line.split("\t") for line in out.splitlines() if "\t" in line)}


class SnapshotWatch(threading.Thread):
    """Records when each Keeper node finishes a snapshot, polling its `lgif` four times a second."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.done: list[tuple[float, int, int]] = []
        self.halt = threading.Event()

    def run(self) -> None:
        last: dict[int, int] = {}
        while not self.halt.is_set():
            for node in KEEPER_NODES:
                try:
                    idx = keeper_lgif(node)["last_snapshot_idx"]
                except (OSError, KeyError, ValueError):
                    continue
                if node in last and idx != last[node]:
                    self.done.append((time.monotonic(), node, idx))
                last[node] = idx
            time.sleep(0.25)

    def since(self, started_at: float | None) -> list[dict]:
        self.halt.set()
        base = started_at or 0.0
        return [{"t": round(t - base, 2), "node": node, "idx": idx} for t, node, idx in self.done]


def scenario_noisy(rate: int = 100, tables: int = 100, hot_tables: int = 16, duration: int = 60) -> str:
    """Quiet tenants' inserts at a steady rate, alone and beside one tenant inserting as fast as 16 writers can."""
    out = {}
    for store in ("keeper", "inodedb"):
        fresh()
        for case in ("alone", "beside"):
            settle(store)
            hot = {"hot_tables": hot_tables, "hot_writers": hot_tables} if case == "beside" else {}
            result = Bench(store, f"noisy-{store}-{case}", tables=tables, rate=rate, warmup=5, duration=duration, **hot).result()
            out[f"{store}/{case}"] = result
            save("noisy", out)
    return render_noisy(out)


def render_noisy(data: dict[str, dict]) -> str:
    rows = []
    for key, result in data.items():
        store, case = key.split("/")
        hot_rate = f"{result['hot']['rate']:,.0f}" if "hot" in result else ""
        rows.append([NAMES[store], case, *latency_row(result)[1:], hot_rate, *replication_cells(result)[:2]])
    return table(["Store", "Quiet tenants", "p50 ms", "p99 ms", "p99.9 ms", "max ms", "Hot tenant inserts/s",
                  "Replication lag p50 ms", "p99 ms"], rows)


FAST_LEASE = {"lease_ms": 600, "renew_every_ms": 100, "takeover_margin_ms": 200}


def scenario_failover(rate: int = 200, tables: int = 200, kill_at: int = 20, restart_at: int = 140, duration: int = 170) -> str:
    """Kills one process with SIGKILL mid-load, restarts it two minutes later, and reports what the inserts saw.

    The restart comes well after any wait ClickHouse's Keeper client makes for one request, three session timeouts
    of 30 s, so a stalled request ends on its own rather than with the killed process's return."""
    cases = [
        ("keeper", "the Keeper leader", None),
        ("keeper", "a Keeper follower", None),
        ("inodedb", "the InodeDB writer, default 5 s lease", None),
        ("inodedb", "the InodeDB writer, 600 ms lease", FAST_LEASE),
        ("inodedb", "a FoundationDB log", None),
    ]
    out = {}
    for store, target, writer in cases:
        fresh(writer)
        settle(store)
        bench = Bench(store, f"failover-{len(out)}", tables=tables, rate=rate, warmup=10, duration=duration)
        bench.event("started")
        started = time.monotonic()
        time.sleep(kill_at)
        if target == "the Keeper leader":
            victim = f"keeper-{keeper_leader()}"
        elif target == "a Keeper follower":
            leader = keeper_leader()
            victim = f"keeper-{next(n for n in KEEPER_NODES if n != leader)}"
        elif target.startswith("the InodeDB writer"):
            victim = "inodedb-writer"
        else:
            victim = f"fdb-{FDB_PROCESSES[0][0]}"
        log(f"killing {victim}")
        stop(victim, signal.SIGKILL)
        time.sleep(max(0.0, restart_at - (time.monotonic() - started)))
        log(f"restarting {victim}")
        if victim.startswith("keeper-"):
            keeper_start(int(victim.split("-")[1]))
        elif victim == "inodedb-writer":
            inodedb_start("writer", writer)
        else:
            port, role, zone = FDB_PROCESSES[0]
            fdb_start(port, role, zone)
        result = bench.result()
        result.update(target=target, kill_at=kill_at, restart_at=restart_at)
        out[target] = result
        save("failover", out)
        for node in KEEPER_NODES:
            if (keeper_dir(node) / "log/keeper.log").exists():
                shutil.copy(keeper_dir(node) / "log/keeper.log", RESULTS / f"failover-{len(out) - 1}-keeper-{node}.log")
    return render_failover(out)


def render_failover(data: dict[str, dict]) -> str:
    rows = []
    for target, result in data.items():
        q = result["quiet"]
        rows.append([target, f"{q['latency_ms']['max'] / 1000:.1f}", f"{q['latency_ms']['p99']:,.0f}",
                     f"{q['latency_ms']['p999']:,.0f}", str(sum(1 for s in q["series"] if s["max"] > 1000)),
                     f"{q['retried_inserts']:,}", f"{q['errors']:,}", str(result["requests"]["reconnects"])])
    return table(["SIGKILL to", "Longest insert s", "p99 ms", "p99.9 ms", "Seconds with an insert over 1 s",
                  "Inserts retried", "Inserts lost", "Sessions replaced"], rows)


def keeper_snapshot(node: int) -> tuple[float, int]:
    """Asks a node for a snapshot and times it; returns the seconds and the snapshot's bytes."""
    def last() -> int:
        return keeper_lgif(node)["last_snapshot_idx"]

    before = last()
    began = time.monotonic()
    four_letter(KEEPER_CLIENT_PORT + node, "csnp")
    while last() == before:
        time.sleep(0.05)
    seconds = time.monotonic() - began
    snapshots = sorted((keeper_dir(node) / "coordination/snapshots").glob("snapshot_*"), key=lambda p: p.stat().st_mtime)
    return seconds, snapshots[-1].stat().st_size if snapshots else 0


def keeper_restart() -> float:
    """Kills all three nodes, as a power loss does, and times their restart until a leader serves."""
    for node in KEEPER_NODES:
        stop(f"keeper-{node}", signal.SIGKILL)
    began = time.monotonic()
    for node in KEEPER_NODES:
        keeper_start(node)
    keeper_leader(timeout=1800)
    probe = subprocess.run([str(BENCH_BIN), "keeper-creates", "--endpoints", keeper_endpoints(), "--duration", "0.1"],
                           capture_output=True, text=True, timeout=600)
    if '"errors":0' not in probe.stdout.replace(" ", ""):
        raise RuntimeError(f"Keeper did not serve after its restart: {probe.stdout} {probe.stderr}")
    return time.monotonic() - began


def inodedb_serving(timeout: float = 1800) -> None:
    idb = ROOT / "inodedb/target/release/idb"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        probe = subprocess.run([str(idb), "--endpoint", inodedb_endpoint("writer"), "--key", inodedb_key(), "ls", "bench"],
                               capture_output=True, timeout=60)
        if probe.returncode == 0:
            return
        time.sleep(0.1)
    raise RuntimeError("InodeDB did not serve after its restart")


def inodedb_restart() -> float:
    """Kills the writer and the standby, and times a writer's restart until it serves."""
    stop("inodedb-standby", signal.SIGKILL)
    stop("inodedb-writer", signal.SIGKILL)
    began = time.monotonic()
    inodedb_start("writer")
    inodedb_serving()
    seconds = time.monotonic() - began
    inodedb_start("standby")
    return seconds


def fdb_disk_bytes() -> int:
    return sum(du_bytes(STATE / f"fdb/{port}/data") for port, _, _ in FDB_PROCESSES)


def fdb_rss_bytes() -> int:
    return sum(rss_bytes(f"fdb-{port}") for port, _, _ in FDB_PROCESSES)


def scenario_tenants(tables: int = 10_000, tenants: int = 1_000, rate: int = 200, duration: int = 180) -> str:
    """Many tenants' tables, each holding what steady inserts leave: what each store keeps for them, how long a
    snapshot and a restart take, and inserts on top."""
    # Half a merge's worth of parts, and the log entries `min_replicated_logs_to_keep` keeps, so the inserts on top
    # start from steady state rather than a burst of merges and log trimming.
    fill = {"fill_parts": 5, "fill_dedup": 1000, "fill_log": 10}
    out = {}
    for store in ("keeper", "inodedb"):
        fresh()
        bench = Bench(store, f"tenants-{store}", pause=True, tables=tables, tenants=tenants, rate=rate, warmup=10,
                      duration=duration, **fill)
        ready = bench.event("ready")
        facts: dict[str, object] = {"fill_s": ready["fill_s"] + ready["create_s"]}
        if store == "keeper":
            leader = keeper_leader()
            mntr = keeper_mntr(leader)
            facts["znodes"] = int(mntr["zk_znode_count"])
            facts["data_bytes"] = int(mntr["zk_approximate_data_size"])
            facts["rss_bytes"] = [rss_bytes(f"keeper-{n}") for n in KEEPER_NODES]
            facts["snapshot_s"], facts["snapshot_bytes"] = keeper_snapshot(leader)
            facts["disk_bytes"] = sum(du_bytes(keeper_dir(n) / "coordination") for n in KEEPER_NODES)
        else:
            facts["writer_rss_bytes"] = rss_bytes("inodedb-writer")
            facts["standby_rss_bytes"] = rss_bytes("inodedb-standby")
            facts["fdb_rss_bytes"] = fdb_rss_bytes()
            facts["disk_bytes"] = fdb_disk_bytes()
            fdb_settle()
        watch = SnapshotWatch()
        if store == "keeper":
            watch.start()
        bench.go()
        result = bench.result()
        result["keeper_snapshots"] = watch.since(bench.started_at)
        if store == "keeper":
            facts["restart_s"] = keeper_restart()
            facts["rss_after_restart_bytes"] = [rss_bytes(f"keeper-{n}") for n in KEEPER_NODES]
        else:
            facts["restart_s"] = inodedb_restart()
            facts["writer_rss_after_restart_bytes"] = rss_bytes("inodedb-writer")
        result["facts"] = facts
        out[store] = result
        save("tenants", out)
        log(f"{store}: {facts}")
    return render_tenants(out)


def render_tenants(data: dict[str, dict]) -> str:
    rows = []
    for store, result in data.items():
        facts = result["facts"]
        lat = result["quiet"]["latency_ms"]
        if store == "keeper":
            memory = f"{max(facts['rss_bytes']) / 2**30:.1f} GiB on each of 3 nodes"
            snapshot = f"{facts['snapshot_s']:.1f}"
        else:
            memory = (f"{facts['writer_rss_bytes'] / 2**30:.1f} GiB writer, {facts['standby_rss_bytes'] / 2**30:.1f} GiB standby, "
                      f"{facts['fdb_rss_bytes'] / 2**30:.1f} GiB FoundationDB")
            snapshot = ""
        rows.append([NAMES[store], memory, f"{facts['disk_bytes'] / 2**30:.1f}", snapshot, f"{facts['restart_s']:.1f}",
                     f"{lat['p50']:.1f}", f"{lat['p99']:.1f}", f"{lat['max']:,.1f}", *replication_cells(result)[:2]])
    return table(["Store", "Memory", "Disk GiB", "Snapshot s", "Restart s", "Insert p50 ms", "p99 ms", "max ms",
                  "Replication lag p50 ms", "p99 ms"], rows)


SCENARIOS = {
    "inserts": scenario_inserts,
    "tail": scenario_tail,
    "noisy": scenario_noisy,
    "failover": scenario_failover,
    "tenants": scenario_tenants,
}
RENDERERS = {
    "inserts": render_inserts,
    "tail": render_tail,
    "noisy": render_noisy,
    "failover": render_failover,
    "tenants": render_tenants,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", nargs="+")
    parser.add_argument("--wipe", action="store_true")
    args = parser.parse_args()
    if args.command == ["up"]:
        up()
    elif args.command == ["down"]:
        down(args.wipe)
    elif args.command == ["report"]:
        for name, render in RENDERERS.items():
            path = RESULTS / f"{name}.json"
            if path.exists():
                print(f"\n## {name}\n\n{render(json.loads(path.read_text()))}\n")
    else:
        names = list(SCENARIOS) if args.command == ["all"] else args.command
        unknown = [n for n in names if n not in SCENARIOS]
        if unknown:
            parser.error(f"unknown scenarios {unknown}; choose from {list(SCENARIOS)}")
        ensure_binaries()
        try:
            for name in names:
                markdown = SCENARIOS[name]()
                (RESULTS / f"{name}.md").write_text(markdown + "\n")
                print(f"\n## {name}\n\n{markdown}\n", flush=True)
        finally:
            down(wipe=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
