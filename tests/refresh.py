#!/usr/bin/env python3
"""What a refresh of a table's parts costs when their small files live in S3, and what a failed one leaves.

A replica refreshes a table that gained `PARTS` parts, with S3 a 20 ms round trip away. The writer keeps no file
inline, so each part costs the replica several reads. The replica refreshes when `SYSTEM RESTART DISK` says so.

- `side_by_side`: the refresh takes a fraction of the time its reads take one after another, and every query during
  it sees the parts up to some block, none missing in between.
- `slow`: while the middle part of a refresh is still loading, queries see the parts before it.
- `failure`: a refresh whose middle part fails to load adds the parts before it and none behind it, and the next
  refresh adds the rest.
- `refused`: S3 refuses a read of the middle part, as it does once credentials have run out. Whichever file it is, the
  refresh adds the parts before it alone; a writer that attaches fails, and the table keeps every part. A
  `CHECK TABLE` fails when S3 refuses it a read or the connection breaks.
- `merged`: parts merged away stay, with the updates that apply to them, until the merged part has loaded. When that
  part is broken, the replica reads what the disk still holds of the parts it was merged from.

    python3 tests/refresh.py [scenario ...]
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import threading
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bighouse import fleet, stack  # noqa: E402

PARTS = 30
ROUND_TRIP = 0.02
FAIL_MIDDLE = "merge_tree_refresh_load_part_throw_once"
HOLD_MIDDLE = "merge_tree_refresh_load_part_pause"
# The writer removes old parts, and patches it has merged, within a second or two.
FAST_CLEANUP = ("<old_parts_lifetime>0</old_parts_lifetime><merge_tree_clear_old_parts_interval_seconds>0</merge_tree_clear_old_parts_interval_seconds>"
                "<cleanup_delay_period>1</cleanup_delay_period><cleanup_delay_period_random_add>0</cleanup_delay_period_random_add>"
                "<max_cleanup_delay_period>1</max_cleanup_delay_period>")
# The blocks of the first part and of the new parts before the middle one.
BEFORE_THE_MIDDLE = list(range(1, PARTS // 2 + 2))
failures = 0


def check(ok: bool, what: str, detail: str = "") -> bool:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'} {what}" + (f": {detail}" if detail and not ok else ""), flush=True)
    return ok


class S3Proxy:
    """A proxy to s3proxy, at `endpoint`. A subclass serves each connection."""

    def __init__(self) -> None:
        self.endpoint = ""
        self.loop = asyncio.new_event_loop()
        started = threading.Event()
        threading.Thread(target=self._run, args=(started,), daemon=True).start()
        if not started.wait(10):
            raise RuntimeError("the proxy to S3 did not start")

    def _run(self, started: threading.Event) -> None:
        async def serve() -> None:
            server = await asyncio.start_server(self._connection, "127.0.0.1", 0)
            self.endpoint = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            started.set()
            await server.serve_forever()

        self.loop.run_until_complete(serve())

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raise NotImplementedError

    async def _upstream(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        s3 = urlsplit(stack.S3_ENDPOINT)
        return await asyncio.open_connection(s3.hostname, s3.port)


class DistantS3(S3Proxy):
    """Delivers every byte half a round trip after it was sent."""

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        there_reader, there_writer = await self._upstream()
        await asyncio.gather(self._pipe(reader, there_writer), self._pipe(there_reader, writer), return_exceptions=True)

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        chunks: asyncio.Queue = asyncio.Queue()

        async def deliver() -> None:
            while (item := await chunks.get()) is not None:
                at, data = item
                await asyncio.sleep(at - self.loop.time())
                writer.write(data)
            writer.close()

        delivery = asyncio.ensure_future(deliver())
        try:
            while data := await reader.read(1 << 16):
                chunks.put_nowait((self.loop.time() + ROUND_TRIP / 2, data))
        finally:
            chunks.put_nowait(None)
            await delivery


class RefusingS3(S3Proxy):
    """Answers requests for the object `refused` names with the error `code`, by default as S3 does once credentials
    have run out, or cuts the connection when there is no code. Keeps the keys asked for."""

    refused = ""
    code = "AccessDenied"

    def __init__(self) -> None:
        self.asked: set[str] = set()
        super().__init__()

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Serves one request and closes, so every request comes on a connection of its own."""
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            key = head.split(b" ")[1].split(b"?")[0].decode().removeprefix(f"/{stack.S3_BUCKET}/")
            self.asked.add(key)
            if key == self.refused:
                if self.code:
                    body = f"<Error><Code>{self.code}</Code><Message>Access Denied</Message></Error>".encode()
                    status = b"404 Not Found" if self.code == "NoSuchKey" else b"403 Forbidden"
                    writer.write(b"HTTP/1.1 %b\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(body)) + body)
                return
            lines = [line for line in head.split(b"\r\n")[:-2] if not line.lower().startswith(b"connection:")]
            there_reader, there_writer = await self._upstream()
            there_writer.write(b"\r\n".join([*lines, b"Connection: close", b"", b""]))
            await asyncio.gather(self._pipe(reader, there_writer), self._pipe(there_reader, writer), return_exceptions=True)
        except asyncio.IncompleteReadError:
            pass  # the client opened a connection and sent nothing
        finally:
            writer.close()

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(1 << 16):
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()


class Run:
    """A writer that keeps every file in S3, and a replica that reaches S3 through a proxy, over one table of a row a part."""

    def __init__(self, name: str, index: int, s3: S3Proxy | None = None, columns: str = "k UInt64, v String", settings: str = ""):
        self.columns, self.settings = columns, settings
        root = f"refresh/{name}/{uuid.uuid4().hex[:8]}"
        slug = root.replace("/", "-")
        merge_tree = f"<storage_policy>{fleet.DISK}</storage_policy>"
        self.writer = stack.Server(
            name=f"{slug}-writer", tcp_port=29700 + index, http_port=29710 + index, interserver_port=29720 + index,
            disks=[stack.inodedb_disk_xml(fleet.DISK, s3_prefix=root, key=stack.mint_key(root, "write"),
                                          extra="<inodedb_inline_file_max_bytes>0</inodedb_inline_file_max_bytes>")],
            policies=[stack.policy_xml(fleet.DISK, fleet.DISK)],
            extra_config=f"<merge_tree>{merge_tree}{FAST_CLEANUP}</merge_tree>" + fleet.database_disk_xml(),
        )
        # The replica gives up on a connection that breaks after a few tries.
        replica_disk = (fleet.replica_disk_xml(s3_prefix=root, key=stack.mint_key(root, "read"))
                        .replace(stack.S3_ENDPOINT, (s3 or DistantS3()).endpoint)
                        .replace("<readonly>", "<s3_retry_attempts>2</s3_retry_attempts><readonly>"))
        self.replica = stack.Server(
            name=f"{slug}-replica", tcp_port=29730 + index, http_port=29740 + index, interserver_port=29750 + index,
            disks=[replica_disk],
            policies=[stack.policy_xml(fleet.DISK, fleet.DISK)],
            extra_config=f"<merge_tree>{merge_tree}</merge_tree>",
        )

    def __enter__(self) -> "Run":
        try:
            self.writer.start()
            self.replica.start()
            self.writer.query("CREATE DATABASE r")
            # The writer merges only when a test asks for it.
            self.writer.query(f"CREATE TABLE r.t ({self.columns}) ENGINE = MergeTree ORDER BY k SETTINGS "
                              f"max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1{self.settings}")
            self.writer.query("INSERT INTO r.t VALUES (0, 'first')")
            # The definitions are in S3 too, where `bighouse/catalog.py` does not look, so the writer names the database.
            database = self.writer.value("SELECT uuid FROM system.databases WHERE name = 'r'")
            self.replica.query(f"ATTACH DATABASE r UUID '{database}' ENGINE = Atomic SETTINGS disk = '{fleet.DISK}'")
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise
        return self

    def __exit__(self, *error: object) -> None:
        for server in (self.replica, self.writer):
            server.stop()
            if not failures and not any(error):
                server.wipe()

    def insert(self, first: int, parts: int) -> None:
        """Adds parts of a row each, whose rows count on from `first`."""
        self.writer.query(f"INSERT INTO r.t SELECT number + {first}, 'more' FROM numbers({parts}) "
                          "SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_insert_threads = 1")

    def parts(self, only: str = "1") -> set[str]:
        return {*self.writer.value(f"SELECT arrayStringConcat(groupArray(name), ' ') FROM system.parts WHERE database = 'r' AND table = 't' AND {only}").split()}

    def merge(self, held: set[str] = frozenset()) -> str:
        """Merges the table to one part, whose name it returns once the disk holds no other part than those `held`."""
        self.writer.query("OPTIMIZE TABLE r.t FINAL")
        (merged,) = self.parts("active AND NOT startsWith(name, 'patch')")
        deadline = time.monotonic() + 30
        while (parts := self.parts()) != {merged} | held:
            if time.monotonic() > deadline:
                raise RuntimeError(f"the writer has {parts}, beside {merged}")
            time.sleep(0.1)
        return merged

    def refresh(self) -> None:
        self.replica.query(f"SYSTEM RESTART DISK {fleet.DISK}")

    def blocks(self) -> list[int]:
        """The blocks the replica sees, a part each, in order."""
        blocks = self.replica.value("SELECT arrayStringConcat(arraySort(groupArray(min_block_number)), ' ') FROM system.parts "
                                    "WHERE database = 'r' AND table = 't' AND active")
        return [int(block) for block in blocks.split()]

    def files(self, part: str) -> dict[str, str]:
        """The files of a part, each with its object's key."""
        part = f"/{part}/"
        found = self.writer.value(f"SELECT splitByString('{part}', local_path)[2], remote_path FROM system.remote_data_paths WHERE position(local_path, '{part}') > 0")
        return dict(line.split("\t") for line in found.splitlines())

    def event(self, name: str) -> int:
        return int(self.replica.value(f"SELECT sum(value) FROM system.events WHERE event = '{name}'"))


def error_of(action: Callable[[], object]) -> str:
    try:
        action()
    except Exception as e:  # noqa: BLE001
        return str(e)
    return ""


def side_by_side(index: int) -> None:
    with Run("side", index) as run, ThreadPoolExecutor(1) as executor:
        reads = run.event("S3GetObject")
        run.insert(1, 1)
        run.refresh()
        one_part = run.event("S3GetObject") - reads
        check(one_part > 1, "a part costs reads from S3", str(one_part))

        run.insert(2, PARTS)
        reads, refreshing = run.event("S3GetObject"), run.event("LoadedDataPartsMicroseconds")
        refresh = executor.submit(run.refresh)
        seen = [run.blocks()]
        while not refresh.done():
            seen.append(run.blocks())
        refresh.result()
        reads = run.event("S3GetObject") - reads
        seconds = (run.event("LoadedDataPartsMicroseconds") - refreshing) / 1e6
        total = PARTS + 2
        check(run.blocks() == list(range(1, total + 1)), f"the replica sees {PARTS} new parts", str(run.blocks()))
        gaps = [blocks for blocks in seen if blocks != list(range(1, len(blocks) + 1))]
        check(not gaps, f"{len(seen)} looks at the table find the parts up to some block", str(gaps[:1]))
        check(reads == PARTS * one_part, "the refresh loads each part once", f"{reads} reads, {one_part} a part")
        check(run.replica.value("SELECT count(), sum(k) FROM r.t") == f"{total}\t{sum(range(total))}", "the replica reads their rows")
        in_turn = PARTS * one_part * ROUND_TRIP
        print(f"    {PARTS} parts of {one_part} reads: {in_turn:.1f} s one after another, {seconds:.2f} s refreshing")
        check(seconds < in_turn / 3, "the parts load side by side", f"{seconds:.2f} s")


def slow(index: int) -> None:
    with Run("slow", index) as run, ThreadPoolExecutor(1) as executor:
        run.insert(1, PARTS)
        run.replica.query(f"SYSTEM ENABLE FAILPOINT {HOLD_MIDDLE}")
        refresh = executor.submit(run.refresh)
        deadline = time.monotonic() + 10
        while run.blocks() != BEFORE_THE_MIDDLE and time.monotonic() < deadline:
            time.sleep(0.02)
        check(run.blocks() == BEFORE_THE_MIDDLE and not refresh.done(), "the parts before one still loading join the table", str(run.blocks()))
        run.replica.query(f"SYSTEM DISABLE FAILPOINT {HOLD_MIDDLE}")
        refresh.result()
        check(run.blocks() == list(range(1, PARTS + 2)), "the rest join once it has loaded", str(run.blocks()))


def failure(index: int) -> None:
    with Run("failure", index) as run:
        run.insert(1, PARTS)
        run.replica.query(f"SYSTEM ENABLE FAILPOINT {FAIL_MIDDLE}")
        error = error_of(run.refresh)
        check("Injected failure to load part" in error, "the middle part of a refresh fails to load", error)
        check(run.blocks() == BEFORE_THE_MIDDLE, "the refresh adds the parts before it and none behind it", str(run.blocks()))
        run.refresh()
        check(run.blocks() == list(range(1, PARTS + 2)), "the next refresh adds the rest", str(run.blocks()))
        check(run.replica.value("SELECT count(), sum(k) FROM r.t") == f"{PARTS + 1}\t{sum(range(PARTS + 1))}", "the replica reads their rows")


def refused(index: int) -> None:
    s3 = RefusingS3()
    with Run("refused", index, s3, "k UInt64, v String, PROJECTION by_v (SELECT v, count() GROUP BY v)") as run:
        rows = f"{PARTS + 2}\t{sum(range(PARTS + 2))}"
        s3.asked.clear()
        run.insert(1, 1)
        run.refresh()
        read = sorted(name for name, key in run.files("all_2_2_0").items() if key in s3.asked)
        check({"checksums.txt", "columns.txt", "count.txt", "by_v.proj/checksums.txt"} <= {*read}, f"a part and its projection load from {len(read)} files", str(read))

        run.insert(2, PARTS)
        before, middle = list(range(1, PARTS // 2 + 3)), f"all_{PARTS // 2 + 3}_{PARTS // 2 + 3}_0"
        files, wrong = run.files(middle), []
        for name in read:
            s3.refused = files[name]
            error = error_of(run.refresh)
            if "Access Denied" not in error or run.blocks() != before:
                wrong.append((name, run.blocks(), error[:200]))
                break
        check(not wrong, "whichever file S3 refuses, a refresh fails, and adds the parts before the refused one alone", str(wrong))

        s3.refused = files["checksums.txt"]
        run.writer.stop()
        direct = run.writer.disks
        run.writer.disks = [disk.replace(stack.S3_ENDPOINT, s3.endpoint) for disk in direct]
        error = error_of(lambda: (run.writer.start(), run.writer.query("SELECT count() FROM r.t")))
        check(error != "" and "Access Denied" in error + run.writer.log.read_text(), "a writer that attaches while S3 refuses a read fails", error)

        run.writer.stop()
        run.writer.disks = direct
        run.writer.start()
        check(run.writer.value("SELECT count(), sum(k) FROM r.t") == rows, "the writer finds every part once S3 answers",
              run.writer.value("SELECT groupArray(name) FROM system.detached_parts"))
        s3.refused = ""
        run.refresh()
        check(run.replica.value("SELECT count(), sum(k) FROM r.t") == rows, "and so does the replica", str(run.blocks()))

        passes = {"check_query_single_value_result": 1}
        check(run.replica.value("CHECK TABLE r.t", settings=passes) == "1", "the replica's table passes a check")
        for name, s3.code in ("data.bin", "AccessDenied"), ("serialization.json", "AccessDenied"), ("data.bin", "SignatureDoesNotMatch"), ("data.bin", ""):
            s3.refused = files[name]
            s3.asked.clear()
            error = error_of(lambda: run.replica.query("CHECK TABLE r.t", settings=passes))
            check("S3_ERROR" in error and files[name] in s3.asked, f"a check fails when S3 answers a read of {name} with {s3.code or 'a cut connection'}", error)
        s3.refused = ""
        check(run.replica.value("CHECK TABLE r.t", settings=passes) == "1", "and passes once S3 answers")


def merged(index: int) -> None:
    s3 = RefusingS3()
    with Run("merged", index, s3, settings=", enable_block_number_column = 1, enable_block_offset_column = 1") as run, ThreadPoolExecutor(1) as executor:
        def seen() -> str:
            return run.replica.value("SELECT count(), sum(k), countIf(v = 'updated') FROM r.t")

        run.insert(1, 2)
        run.writer.query("UPDATE r.t SET v = 'updated' WHERE k = 1")
        run.refresh()
        check(seen() == "3\t3\t1", "the replica applies an update", seen())
        s3.refused = run.files(run.merge())["checksums.txt"]
        error = error_of(run.refresh)
        check("Access Denied" in error, "a refresh that S3 refuses the merged part fails", error)
        check(seen() == "3\t3\t1", "the replica still reads the parts merged away, with their update", seen())
        s3.refused = ""
        run.refresh()
        check(run.blocks() == [1] and seen() == "3\t3\t1", "and the merged part once it loads", f"{run.blocks()} {seen()}")

        # A query keeps the parts it reads on the writer's disk, while the part merged from them is merged in turn.
        run.writer.query("TRUNCATE TABLE r.t")
        run.insert(1, 3)
        held = run.parts("active AND rows > 0")
        reading = executor.submit(error_of, lambda: run.writer.query(
            "SELECT sleepEachRow(20) FROM r.t SETTINGS max_threads = 1, max_block_size = 1, function_sleep_max_microseconds_per_block = 100000000", timeout=120))
        deadline = time.monotonic() + 30
        while run.writer.value("SELECT count() FROM system.processes WHERE read_rows > 0 AND query LIKE 'SELECT sleepEachRow%'") == "0":
            if reading.done() or time.monotonic() > deadline:
                raise RuntimeError(f"the query that holds the parts read nothing: {reading.result() if reading.done() else 'it has yet to start'}")
            time.sleep(0.05)
        run.merge(held)
        run.refresh()
        check(len(run.blocks()) == 1 and seen() == "3\t6\t0", "the replica reads a part whose sources are still on the disk", f"{run.blocks()} {seen()}")
        run.insert(4, 1)
        s3.refused, s3.code = run.files(run.merge(held))["checksums.txt"], "NoSuchKey"
        run.refresh()
        check(len(run.blocks()) == 3 and seen() == "3\t6\t0", "and reads those once that part is gone and the one merged from it is broken", f"{run.blocks()} {seen()}")
        run.writer.query("KILL QUERY WHERE query LIKE 'SELECT sleepEachRow%'")
        reading.result()


SCENARIOS = {"side_by_side": side_by_side, "slow": slow, "failure": failure, "refused": refused, "merged": merged}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("scenarios", nargs="*", choices=[*SCENARIOS, []], help="the scenarios to run; all by default")
    for index, name in enumerate(parser.parse_args().scenarios or SCENARIOS):
        print(f"== {name}", flush=True)
        SCENARIOS[name](index)
    print(f"{failures} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
