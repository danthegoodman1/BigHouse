#!/usr/bin/env python3
"""What a refresh of a table's parts costs when their small files live in S3, and what a failed one leaves.

A replica refreshes a table that gained `PARTS` parts, with S3 a 20 ms round trip away. The writer keeps no file
inline, so each part costs the replica several reads. The replica refreshes when `SYSTEM RESTART DISK` says so.

- `side_by_side`: the refresh takes a fraction of the time its reads take one after another, and every query during
  it sees the parts up to some block, none missing in between.
- `slow`: while the middle part of a refresh is still loading, queries see the parts before it.
- `failure`: a refresh whose middle part fails to load adds the parts before it and none behind it, and the next
  refresh adds the rest.

    python3 tests/refresh.py [scenario ...]
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bighouse import fleet, stack  # noqa: E402

PARTS = 30
ROUND_TRIP = 0.02
FAIL_MIDDLE = "merge_tree_refresh_load_part_throw_once"
HOLD_MIDDLE = "merge_tree_refresh_load_part_pause"
# The blocks of the first part and of the new parts before the middle one.
BEFORE_THE_MIDDLE = list(range(1, PARTS // 2 + 2))
failures = 0


def check(ok: bool, what: str, detail: str = "") -> bool:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'} {what}" + (f": {detail}" if detail and not ok else ""), flush=True)
    return ok


class DistantS3:
    """A proxy to s3proxy that delivers every byte half a round trip after it was sent."""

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
        s3 = urlsplit(stack.S3_ENDPOINT)
        there_reader, there_writer = await asyncio.open_connection(s3.hostname, s3.port)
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


class Run:
    """A writer that keeps every file in S3, and a replica for which S3 is far away, over one table of a row a part."""

    def __init__(self, name: str, index: int):
        root = f"refresh/{name}/{uuid.uuid4().hex[:8]}"
        slug = root.replace("/", "-")
        merge_tree = f"<storage_policy>{fleet.DISK}</storage_policy>"
        self.writer = stack.Server(
            name=f"{slug}-writer", tcp_port=29700 + index, http_port=29710 + index, interserver_port=29720 + index,
            disks=[stack.inodedb_disk_xml(fleet.DISK, s3_prefix=root, key=stack.mint_key(root, "write"),
                                          extra="<inodedb_inline_file_max_bytes>0</inodedb_inline_file_max_bytes>")],
            policies=[stack.policy_xml(fleet.DISK, fleet.DISK)],
            extra_config=f"<merge_tree>{merge_tree}</merge_tree>" + fleet.database_disk_xml(),
        )
        self.replica = stack.Server(
            name=f"{slug}-replica", tcp_port=29730 + index, http_port=29740 + index, interserver_port=29750 + index,
            disks=[fleet.replica_disk_xml(s3_prefix=root, key=stack.mint_key(root, "read")).replace(stack.S3_ENDPOINT, DistantS3().endpoint)],
            policies=[stack.policy_xml(fleet.DISK, fleet.DISK)],
            extra_config=f"<merge_tree>{merge_tree}</merge_tree>",
        )

    def __enter__(self) -> "Run":
        try:
            self.writer.start()
            self.replica.start()
            self.writer.query("CREATE DATABASE r")
            self.writer.query("CREATE TABLE r.t (k UInt64, v String) ENGINE = MergeTree ORDER BY k")
            self.writer.query("SYSTEM STOP MERGES r.t")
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

    def refresh(self) -> None:
        self.replica.query(f"SYSTEM RESTART DISK {fleet.DISK}")

    def blocks(self) -> list[int]:
        """The blocks the replica sees, a part each, in order."""
        blocks = self.replica.value("SELECT arrayStringConcat(arraySort(groupArray(min_block_number)), ' ') FROM system.parts "
                                    "WHERE database = 'r' AND table = 't' AND active")
        return [int(block) for block in blocks.split()]

    def event(self, name: str) -> int:
        return int(self.replica.value(f"SELECT sum(value) FROM system.events WHERE event = '{name}'"))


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
        try:
            run.refresh()
            error = ""
        except Exception as e:  # noqa: BLE001
            error = str(e)
        check("Injected failure to load part" in error, "the middle part of a refresh fails to load", error)
        check(run.blocks() == BEFORE_THE_MIDDLE, "the refresh adds the parts before it and none behind it", str(run.blocks()))
        run.refresh()
        check(run.blocks() == list(range(1, PARTS + 2)), "the next refresh adds the rest", str(run.blocks()))
        check(run.replica.value("SELECT count(), sum(k) FROM r.t") == f"{PARTS + 1}\t{sum(range(PARTS + 1))}", "the replica reads their rows")


SCENARIOS = {"side_by_side": side_by_side, "slow": slow, "failure": failure}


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
