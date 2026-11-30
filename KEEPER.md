# Why not Keeper

BigHouse keeps ClickHouse's metadata in InodeDB on FoundationDB rather than in ClickHouse Keeper, through which `ReplicatedMergeTree` coordinates its replicas and in which ClickHouse Cloud's `keeper` metadata type keeps a disk's file tree (that type ships only in Cloud builds). `tests/keeper.py` replays ClickHouse 26.10's own metadata requests against a three-server Keeper and against InodeDB on a triple-replicated FoundationDB, on one machine:

- **Keeper is slow.** A Keeper insert waits for three round trips in turn, two of them writes that sync on a quorum; an InodeDB insert waits for one commit. From one writer, InodeDB takes 177 inserts a second, and Keeper 32 with one replica per table and 20 with two; from 16 writers, InodeDB takes 954, and Keeper 193 and 230. At a steady 200 inserts a second, Keeper's median insert takes 68.5 ms and InodeDB's 11.5 ms.
- **Keeper's tail is long, and grows with the tree.** Over ten minutes at 200 inserts a second, Keeper's p99.9 is 573 ms against InodeDB's 276 ms, and its worst stalls follow its snapshots. With 10,000 tables, Keeper's p99 reaches 673 ms and its longest insert 1.29 s; InodeDB's are 145 ms and 530 ms.
- **Keeper keeps every tenant in memory on every server.** For 10,000 tables, each Keeper server holds the whole tree, 5.3 GiB, writes all of it to a snapshot every 100,000 log entries, and loads all of it before it serves after a restart. Each replica of a table adds 3 to 4 Keeper writes per insert; InodeDB's readers add none.
- **Losing Keeper's leader costs every server its session.** Killing the leader stalled inserts for up to 8.4 s, sent 200 of them back to retry, and made all 8 servers open new sessions and re-register every replica. Killing InodeDB's writer stalled inserts for up to 7.0 s at the default 5 s lease and 1.7 s at a 600 ms lease; its client resent each batch itself, so every insert landed on its first try.

InodeDB loses some comparisons too, listed under [Where InodeDB costs more](#where-inodedb-costs-more).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/keeper-dark.png">
  <img src="docs/images/keeper-light.png" alt="Inserts a second from 1 writer: Keeper 32 with 1 replica per table and 20 with 2, InodeDB on FoundationDB 177. From 16 writers: 193, 230 and 954. At 200 inserts a second over 200 tables, the median insert takes 68.5 ms on Keeper and 11.5 ms on InodeDB, and p99.9 573 ms and 276 ms. With 10,000 tables, p99 is 673 ms and 145 ms, and the longest insert 1,289 ms and 530 ms.">
</picture>

## What ClickHouse asks of each store

The load generator sends each store the requests ClickHouse sends it, as recorded from ClickHouse 26.10 itself: `system.zookeeper_log` on two `ReplicatedMergeTree` replicas over Keeper, and the gRPC requests and changefeed of a server writing to an `inodedb` disk.

**Keeper, one insert into a `ReplicatedMergeTree` table with two replicas:**

| Who | Requests | Writes |
|---|---|--:|
| The inserting replica, before the insert returns | `Exists` on the partition's block numbers; `Multi` [`CheckNotExists` on the deduplication hash, `Create` an ephemeral sequential block number]; `Multi` [`Create` the log entry, `Remove` the block number, `Create` the hash, `Create` the part, `Check` the session's node] | 2 |
| The inserting replica's own queue | 5 reads to pull the log; `Multi` [`Create` a queue entry, `Set` the log pointer and the insert time, `Check`]; `Exists` on its part; `Remove` the queue entry; `Multi` [`Set` two insert times] | 3 |
| Each other replica | the same 5 reads and queue `Multi`; 6 reads to pick a source replica; `Multi` [`Create` its own part, `Check`]; `Remove` the queue entry; `Multi` [`Set` two insert times] | 4 |
| Cleanup, every 30 to 40 s | `Exists` on each new hash and `Remove` of hashes past the window, the log trimmed in batches, `List`s of the log, the hashes and the mutations, and a `Remove` of each merged-away part on every replica | |

A merge adds 9 requests from the leader, ending in a `Multi` that writes the merge's log entry; each replica then pulls the entry, records the merged part, and later removes the sources. Each replica runs its queue's entries in parallel, up to `background_fetches_pool_size` (16) at once per server.

**InodeDB, one insert into a table on an `inodedb` disk with shared writers:** a `Stat` of the temporary directory, then one commit fenced on the disk's owner file: `Mkdir` of `tmp_insert_*`, a `Put` of each of the part's 11 files with its bytes inline (16,981 bytes for a 1,000-row part), the `Rename` to the part's final name, a `Put` of the table's block number under the version it read, and a `Put` of the deduplication token. A merge claims its sources, writes the merged part, and renames it while it holds the claims: 3 commits and 13 reads for 10 parts. Cleanup removes each merged-away part in a commit of its own, as `MergeTreeData::clearPartsFromFilesystem` does, then drops the parts' claims in one batch. A server that reads the table writes nothing.

Shared writers are the `inodedb` mode that matches `ReplicatedMergeTree`'s guarantees: several servers insert into one table, each insert takes a block number, and a retried insert lands once.

## Setup

One machine, as in [BENCHMARKS.md](BENCHMARKS.md#machine): an Intel Core Ultra 9 285 (24 cores, 125 GiB), Linux 7.0, governor `performance`, idle states deeper than C1 off, and a Micron NVMe drive whose `fdatasync` takes 2 ms. Every process and every copy of the data shares that drive.

- **Keeper:** three `clickhouse-keeper` 26.10.2.103 servers from the official release, with the settings of its `keeper_config.xml`. Each write syncs the Raft log on a quorum before it answers, and each server snapshots every 100,000 log entries.
- **FoundationDB:** 7.3.79, triple replication on the `ssd-2` engine, one process per role across three zones: three logs, which are also the coordinators, three storage servers, and a cluster controller, master, commit proxy, GRV proxy, resolver, ratekeeper and data distributor.
- **InodeDB:** the commit `inodedb/` pins (v0.2.0), built with FoundationDB, as a writer and a standby with default settings.
- **The load generator** (`bench/`) acts as 8 ClickHouse servers: each holds one Keeper session or one InodeDB client, which all its tables share, as a ClickHouse server does. A table merges once it holds 10 parts, cleans up every 30 s plus up to 10 s, removes merged-away parts 30 s after their merge, and keeps 10,000 deduplication hashes or tokens for up to an hour. ClickHouse waits 480 s before it removes a merged-away part; 30 s reaches steady state within a run. Each table takes one insert at a time.

The load generator's Keeper client speaks ZooKeeper's protocol as ClickHouse's client does, and waits for an answer as ClickHouse 26.10's does: a session timeout of 30 s at a time while the session receives anything, up to three in all. On plain creates of 100-byte nodes it matches ClickHouse's `keeper-bench`: 119 a second from one session at a p50 of 8.1 ms, against `keeper-bench`'s 120 at 7.9 ms, and 1,415 from 16 sessions at 9.3 ms, against 1,389 at 9.3 ms.

## Inserts

`python3 tests/keeper.py inserts`: 1, 16 and 64 writers, each inserting into a table of its own, one insert after another, for 20 s after a 5 s warmup; 3 rounds, with the stores in a different order each round. The table gives each measure's median over the rounds, and the longest insert of any round. Keeper's replication lag runs from the commit of a log entry to a replica's record of the part, and leaves out the part's download between servers.

| Store | Inserts/s | p50 ms | p99 ms | p99.9 ms | Longest ms | Writes per insert | Replication lag p50 ms | p99 ms | Entries behind at the end |
| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: |
| Keeper, 1 replica, 1 writer | 32 | 29.6 | 62.7 | 90.9 | 314.4 | 4.86 | 127 | 219 | 4 |
| Keeper, 2 replicas, 1 writer | 20 | 47.3 | 87.2 | 142.1 | 345.3 | 8.69 | 210 | 338 | 10 |
| InodeDB on FoundationDB, 1 writer | 177 | 5.3 | 13.5 | 19.5 | 41.0 | 1.33 |  |  |  |
| InodeDB on FoundationDB, no inline files, 1 writer | 155 | 4.3 | 34.4 | 101.3 | 140.2 | 1.33 |  |  |  |
| Keeper, 1 replica, 16 writers | 193 | 75.3 | 299.3 | 427.3 | 912.9 | 4.83 | 307 | 1,114 | 65 |
| Keeper, 2 replicas, 16 writers | 230 | 70.7 | 126.8 | 149.0 | 167.6 | 8.40 | 380 | 1,068 | 202 |
| InodeDB on FoundationDB, 16 writers | 954 | 15.9 | 30.4 | 41.0 | 130.6 | 1.33 |  |  |  |
| InodeDB on FoundationDB, no inline files, 16 writers | 930 | 14.0 | 49.8 | 69.6 | 168.7 | 1.33 |  |  |  |
| Keeper, 1 replica, 64 writers | 679 | 88.0 | 314.9 | 689.7 | 857.1 | 4.80 | 373 | 899 | 288 |
| Keeper, 2 replicas, 64 writers | 851 | 77.8 | 127.7 | 148.0 | 384.0 | 5.10 | 6,300 | 15,860 | 20,527 |
| InodeDB on FoundationDB, 64 writers | 1,264 | 39.7 | 156.8 | 223.2 | 2,056.2 | 1.33 |  |  |  |
| InodeDB on FoundationDB, no inline files, 64 writers | 1,652 | 35.3 | 119.7 | 153.2 | 211.5 | 1.33 |  |  |  |

- **InodeDB takes 5.5 to 8.9 times Keeper's inserts from one writer, and 4.1 to 4.9 times from 16.** Each of Keeper's two writes per insert syncs the Raft log on a quorum, 8 ms on this drive, as `keeper-bench` measures too.
- **Each replica multiplies Keeper's writes.** With two replicas, Keeper takes 8.4 to 8.7 writes per insert, all through one Raft log, and each server's one session carries its inserts and its replication in turn. InodeDB takes 1.33 per insert in these runs, merges included, however many servers read the table. The runs end before any merged-away part is removed; steady state, below, costs InodeDB 2.4.
- **At 64 writers, Keeper's second replica falls behind for good.** Keeper takes 851 inserts a second, but entries wait 6.3 s for the second replica at the median and 15.9 s at p99, and 20,527 still wait when the run ends. With one replica, which keeps up, Keeper takes 679.
- **Keeper's tails swing from round to round.** With one replica and 16 writers, p99 ran 133, 299 and 478 ms in the three rounds.
- **At 64 writers, InodeDB's inline files outrun FoundationDB's storage servers.** Each commit carries the part's 17 KB of files, three storage servers write every byte to the one drive, and once their queues fill, FoundationDB's ratekeeper slows commits: p99 reaches 157 ms, and one round's longest insert 2.1 s. With inline files off, records name blobs, and InodeDB takes 1,652 inserts a second at a p99 of 120 ms.

## Ten minutes of steady inserts

`python3 tests/keeper.py tail`: 200 inserts a second over 200 tables, one a second each, for 10 minutes after a 10 s warmup. Each insert is timed from when it was due, so a stall counts against every insert it holds up. Both stores keep up at this rate: Keeper's replicas had nothing left to execute when the run ended.

| Store | Inserts | p50 ms | p99 ms | p99.9 ms | p99.99 ms | Longest ms | Seconds with an insert over 100 ms | Writes per insert | Reads per insert | Replication lag p50 ms | p99 ms |
| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: | --: |
| Keeper, 2 replicas | 120,013 | 68.5 | 191.0 | 572.9 | 687.1 | 741.9 | 532 | 11.88 | 22.51 | 232 | 1,432 |
| InodeDB on FoundationDB | 120,003 | 11.5 | 146.7 | 276.2 | 371.7 | 401.7 | 52 | 2.39 | 2.46 |  |  |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/tail-dark.png">
  <img src="docs/images/tail-light.png" alt="Each second's p99 and longest insert over ten minutes at 200 inserts a second, on a log scale. Keeper: p50 68.5 ms, p99 191 ms, p99.9 573 ms, longest 742 ms, with its two worst stalls, near 700 ms, right after two of its 14 snapshots. InodeDB on FoundationDB: p50 11.5 ms, p99 147 ms, p99.9 276 ms, longest 402 ms.">
</picture>

- **Keeper's median insert takes 6 times InodeDB's**, 68.5 ms against 11.5 ms, and 532 of the 600 seconds held an insert over 100 ms, against InodeDB's 52.
- **Keeper stalls after some of its snapshots.** Each server snapshots every 100,000 log entries, every 42 s at this load. After 2 of the 14, inserts waited up to 742 ms for about 10 s, and after a third, each second's p99 reached 194 ms; the other 11 kept it under 135 ms, against 100 ms in a median second.
- **InodeDB's latency is lower but less even.** In a median second, its p99 is 34 ms against Keeper's 100 ms, but every half minute or so a burst lifts it past 100 ms, in 52 seconds of the 600, and in 20 past 200 ms, against Keeper's 14. Over the run, its p99 is 147 ms against Keeper's 191, its p99.9 276 ms against 573, and its longest insert 402 ms against 742.
- **Steady state costs Keeper 11.9 writes and 22.5 reads per insert** with two replicas, and InodeDB 2.4 commits and 2.5 reads: the insert's commit, 0.3 for merges, and one for each part's removal after its merge. Keeper's second replica recorded each part 232 ms after its insert at the median, and 1.4 s after at p99.

## Many tenants

`python3 tests/keeper.py tenants`: 10,000 tables across 1,000 tenants, each holding what steady inserts leave: 5 parts and 1,000 deduplication hashes or tokens, and in Keeper, two replicas' nodes and 10 log entries. The script measures each store's memory and disk and times a Keeper snapshot, runs 200 inserts a second over all 10,000 tables for three minutes, then kills every process of the store with SIGKILL and times its restart until it serves again.

| Store | Memory | Disk GiB | Snapshot s | Restart s | Insert p50 ms | p99 ms | Longest ms | Replication lag p50 ms | p99 ms |
| --- | --: | --: | --: | --: | --: | --: | --: | --: | --: |
| Keeper, 2 replicas | 5.3 GiB on each of 3 nodes | 5.6 | 3.9 | 8.9 | 66.6 | 673.3 | 1,289.2 | 226 | 5,427 |
| InodeDB on FoundationDB | 2.7 GiB writer, 2.4 GiB standby, 11.3 GiB FoundationDB | 15.5 |  | 6.8 | 9.0 | 144.9 | 530.4 |  |  |

- **Keeper holds the whole tree in memory on every server**: 10.7 million nodes and 2.5 GiB of data, 5.3 GiB on each of the three servers, about 560 KiB per table per server. Keeper 26.10 serves the tree only from memory, with its log and snapshots on disk for recovery, and once its memory passes 90% of the host's (`max_memory_usage_soft_limit_ratio`), it refuses every request that would add to it.
- **InodeDB's memory is caches.** The tree lives on FoundationDB's disks. The writer and the standby cache what they can, 1 GiB of tree and 256 MiB of values by default, and keep the memory they free for reuse; FoundationDB's storage servers keep page caches. At this size the two stores take about the same memory in all, 16 GiB. Keeper's holds the tree three times over; InodeDB's holds caches with fixed budgets.
- **Keeper's inserts slow down as the tree grows.** At the same 200 inserts a second, and with fewer merges than the 200-table run, Keeper's p99 rises from 191 ms to 673 ms, its longest insert from 742 ms to 1.29 s, and its replicas' p99 lag from 1.4 s to 5.4 s. Each server snapshots the whole tree, 325 MiB compressed, every 100,000 log entries, and the slowest seconds follow those snapshots. Each table's cleanup lists its 1,000 hashes, so reads per insert rise from 22.5 to 37.
- **InodeDB's inserts keep their pace**: p50 9.0 ms and p99 145 ms, against 11.5 ms and 147 ms with 200 tables.
- **A restart of all three Keeper servers loads the whole tree before Keeper serves**: 8.9 s here. InodeDB's restart took 6.8 s, most of it the killed writer's 5 s lease and its 1 s margin, and the new writer reads the tree into its cache while it serves.

## A noisy tenant

`python3 tests/keeper.py noisy`: quiet tenants insert 100 times a second over 100 tables for a minute, alone, then beside a hot tenant whose 16 writers insert into 16 tables as fast as the store takes them.

| Store | Quiet tenants | p50 ms | p99 ms | p99.9 ms | Longest ms | Hot tenant inserts/s | Replication lag p50 ms | p99 ms |
| --- | --: | --: | --: | --: | --: | --: | --: | --: |
| Keeper, 2 replicas | alone | 60.0 | 106.5 | 119.1 | 132.4 |  | 207 | 407 |
| Keeper, 2 replicas | beside | 68.3 | 112.0 | 137.3 | 143.4 | 252 | 367 | 2,912 |
| InodeDB on FoundationDB | alone | 10.3 | 24.3 | 31.9 | 37.5 |  |  |  |
| InodeDB on FoundationDB | beside | 18.7 | 91.3 | 147.6 | 187.5 | 724 |  |  |

- **Keeper slows every tenant alike, the hot one included.** The hot tenant's 16 writers get 252 inserts a second, and the quiet tenants' inserts barely slow, from a p99 of 106 ms to 112 ms. Their replicas fall behind instead: p99 replication lag rises from 0.4 s to 2.9 s.
- **InodeDB gives the hot tenant 724 inserts a second, and the quiet tenants pay for it**: their p99 rises 3.8 times, from 24 ms to 91 ms, still under Keeper's with no neighbor. InodeDB puts every tenant's commits through one writer and one FoundationDB cluster; its keys confine each tenant to its own directory, and every tenant draws on the same capacity.

## Failures

`python3 tests/keeper.py failover`: 200 inserts a second over 200 tables for 170 s. At 20 s, one process gets SIGKILL, and it restarts at 140 s. An insert that fails retries until it lands, and lands once: in Keeper through its deduplication hash, in InodeDB through its request id. The p99 and p99.9 cover the whole run.

| SIGKILL to | Longest insert s | p99 ms | p99.9 ms | Seconds with an insert over 1 s | Inserts retried | Inserts lost | Sessions replaced |
| --- | --: | --: | --: | --: | --: | --: | --: |
| the Keeper leader | 8.4 | 5,992 | 8,049 | 4 | 200 | 0 | 8 |
| a Keeper follower | 2.7 | 125 | 1,997 | 2 | 75 | 0 | 3 |
| the InodeDB writer, default 5 s lease | 7.0 | 4,882 | 6,402 | 3 | 0 | 0 | 0 |
| the InodeDB writer, 600 ms lease | 1.7 | 308 | 999 | 1 | 0 | 0 | 0 |
| a FoundationDB log | 5.8 | 4,121 | 5,591 | 3 | 0 | 0 | 0 |

- **Losing Keeper's leader costs every server its session.** The two survivors took 5.0 s to elect a leader and resume, dropped the requests in flight (each logged `Dropped 4 batches with 15 writes and 29 reads` or the like), and meanwhile answered `ZCONNECTIONLOSS`. ClickHouse's client treats that as a lost connection, so all 8 servers open new sessions, which Keeper cannot carry over from the old ones, and re-register each of their replicas' `is_active` nodes, as `ReplicatedMergeTreeRestartingThread` does. 200 inserts had to retry, and the longest waited 8.4 s.
- **Losing a follower costs only the servers it held**: 3 sessions, and inserts waited up to 2.7 s.
- **Losing InodeDB's writer stalls inserts until the standby takes over**: up to 7.0 s with the default 5 s lease, and 1.7 s with a 600 ms lease. The client resends each batch under its request id until the new writer answers, so no insert fails, and none lands twice.
- **Losing a FoundationDB log stalls commits for up to 5.8 s**, while FoundationDB recruits a log elsewhere and recovers.

## Where InodeDB costs more

- **A writer's death waits out its lease.** At the default 5 s lease, killing InodeDB's writer stalled inserts for 7.0 s, about as long as Keeper's 8.4 s for its leader. A 600 ms lease cuts that to 1.7 s, at the price of renewing the lease ten times a second and trusting the servers' clocks to drift less than its 200 ms margin ([InodeDB's BENCHMARKS.md](inodedb/BENCHMARKS.md#failover)). A FoundationDB log's death stalled commits for 5.8 s.
- **Noisy tenants reach quiet ones.** One writer orders every tenant's commits, so a tenant inserting 724 times a second raises the others' p99 3.8 times. InodeDB can run a writer for each group of tenants, each under its own `prefix` in one FoundationDB cluster; these runs used one.
- **Inline files cost write bandwidth.** Each insert's commit carries the part's small files, about 17 KB for a 1,000-row part, where a Keeper insert records a 96-byte part header and leaves the files on the replicas' disks. At 64 writers on this one drive, FoundationDB's storage servers fall behind and throttle commits; with inline files off, they keep up. The files buy fast cold starts ([BENCHMARKS.md](BENCHMARKS.md#reading-the-numbers)).
- **More disk.** 10,000 tables take 15.5 GiB across FoundationDB's three copies, against Keeper's 5.6 GiB, again mostly the inline files.
- **About the same memory at 10,000 tables.** FoundationDB's caches and the writer's and standby's take 16 GiB in all, as Keeper's three servers do. InodeDB's caches have fixed budgets, where Keeper's memory holds the whole tree.
- **One hot table with many writers.** Shared writers of one table take turns at its block number: on this drive one table takes about 305 inserts a second from 2 writers to 8 ([BENCHMARKS.md](BENCHMARKS.md#shared-writers)), where `ReplicatedMergeTree`'s ephemeral sequential nodes let concurrent inserts into one table proceed without retries. The scenarios here insert into each table from one writer at a time.
- **One machine.** Every process and every copy shares one drive and one CPU, and every request stays on the machine. On separate hosts, each store's copies sync on drives of their own, and each round trip adds the network's latency.

## Reproducing

```console
python3 tests/keeper.py all          # every scenario, each on fresh stores, about 90 minutes
python3 tests/keeper.py tail         # one scenario: inserts, tail, noisy, failover or tenants
python3 tests/keeper.py report       # the tables again, from .dev/keeper-bench/results
python3 tests/keeper.py down --wipe  # stop the stores and delete their data
docs/images/render.sh                # the charts, from the data in docs/images/charts.html
```

The script downloads the official Keeper and FoundationDB releases into `build/keeper-bench/`, builds InodeDB's server with FoundationDB there, leaving `inodedb/target/release` as `scripts/dev-up` uses it, and builds the load generator. It needs Rust, `protoc`, `dpkg-deb` and Python 3.11 or later, and listens on `127.0.0.1` ports 29181 to 29183 and 29234 to 29236 for Keeper, 4600 to 4612 for FoundationDB, and 7270 and 7271 for InodeDB.
