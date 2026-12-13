# LSM-KV

A crash-safe, persistent key-value store built from scratch in Java 25 on a log-structured merge-tree, the design behind LevelDB, RocksDB and Cassandra. It speaks the Redis protocol, so `redis-cli` and Redis client libraries work against it unchanged. No runtime dependencies.

[![CI](https://github.com/surya-8143/lsm-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/surya-8143/lsm-kv/actions/workflows/ci.yml)
[![Line coverage](https://img.shields.io/badge/line%20coverage-93%25-brightgreen)](docs/TESTING.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![Java 25](https://img.shields.io/badge/Java-25-orange)](https://adoptium.net/)

## Highlights

- **147k random writes/s and 319k random reads/s** on one thread with 1M keys, p99 under 9 µs. Against RocksDB at the same settings, called from Java: 0.77× on writes, 1.7× on reads (partly the cost of RocksDB's JNI calls). Reads reach 1.15M/s on 8 threads. [Benchmarks](#benchmarks).
- **No acknowledged write lost** in 500 rounds of kill -9 and injected crash points (33,660 acknowledged writes). Simulated power loss checks each sync policy's promise.
- **Group commit across clients:** with `--fsync always`, about 424 writes share each fsync, which brings LSM-KV to 0.75× Redis's throughput with `appendfsync always`.
- **Bloom filters** cut block reads for absent keys by 98% and make those lookups 8× faster. **Leveled compaction** keeps space amplification near 1.1×; **universal compaction** halves write amplification (3.7 vs 7.2) at a cost in space.
- **Built and tested from first principles:**
  - Hand-written core: skip list, write-ahead log, SSTables, LRU cache, loser-tree merge and compaction.
  - Tests: model-based tests against a `TreeMap` oracle, crash and power-loss tests, fuzzing.
  - 93% line coverage.
- **Raft consensus written from scratch** as a deterministic state machine, ready for replication in `v1.1`. A simulator runs thousands of seeded 3- and 5-node clusters through crashes, partitions and lost, duplicated and reordered messages, and checks Raft's safety properties after every step. It catches all seven bugs planted to test it.

## Status

| Milestone | What it adds | State |
|---|---|---|
| Phase 1 | Hand-written skip-list memtable, the full `KvStore` API in memory, model-based tests against `TreeMap` | done |
| Phase 2 | Write-ahead log with group commit and three sync policies; kill-and-recover and simulated power-loss tests | done |
| `v0.1` | SSTables, flush, MANIFEST and crash-safe recovery: a persistent single-node store | done |
| Phase 4 | Bloom filters, sharded LRU block cache, loser-tree merge | done |
| `v0.2` | Leveled compaction (universal as an option), background flush and compaction with write stalls, lock-free memtable reads, write/space amplification metrics | done |
| `v1.0` | Redis-protocol server, baselines (RocksDB, Bitcask), benchmarks, documentation | done |
| Phase 7 | Raft core written from scratch (pre-vote, check-quorum, flow control, ReadIndex) as a deterministic state machine, with a deterministic cluster simulator and scenario tests | done |
| `v1.1` | 3-node replication: the Raft runtime, a file-backed Raft log, TCP transport, cluster mode in the server | planned |

## Architecture

```mermaid
flowchart LR
    client["redis-cli · Jedis · redis-benchmark"] -- "RESP2 over TCP" --> server["Event loop<br/>parse · run · one fsync per round · reply"]
    app["Your Java code"] --> api
    server --> api["KvStore API"]
    api -- "put / delete" --> wq["Write queue<br/>group commit"]
    wq --> wal[("Write-ahead log")]
    wq --> mem["Memtable<br/>skip list"]
    mem -- "full" --> imm["Immutable memtable"]
    imm -- "flush" --> l0[("Level 0 SSTables")]
    l0 -- "compaction" --> ln[("Levels 1–6")]
    api -- "get / scan" --> read["memtable → Bloom filter → block cache → SSTable"]
```

A write is appended to the write-ahead log, fsynced according to the sync policy, and applied to an in-memory skip list. When the skip list reaches 4 MiB it is frozen and a background thread writes it out as a sorted, immutable SSTable, then merges tables down a hierarchy of levels (compaction) so that reads touch few files. A read checks the memtables, then each level's candidate table, skipping tables whose Bloom filter says the key is absent and serving hot blocks from an LRU cache. The MANIFEST records which tables form the store; replacing it by an atomic rename is the commit point of every flush and compaction, so a crash at any moment recovers to a consistent state. [DESIGN.md](docs/DESIGN.md) explains each part; [FORMATS.md](docs/FORMATS.md) specifies every byte on disk.

## Quickstart

Requires JDK 25. The Maven Wrapper downloads Maven itself.

```
./mvnw -B verify        # Bash: build and run all tests
.\mvnw.cmd -B verify    # PowerShell
```

### Run the server

```
java -jar core/target/lsm-kv-core-1.0.0.jar server --dir data --fsync always
redis-cli -p 6380 set hello world
redis-cli -p 6380 get hello
```

No local `redis-cli`? Start the server with `--bind 0.0.0.0` and use Docker's:

```
docker run --rm -it redis:7.4 redis-cli -h host.docker.internal -p 6380
```

| Flag | Default | Meaning |
|---|---|---|
| `--dir` | `data` | store directory |
| `--port` | `6380` | TCP port (`0` picks a free one) |
| `--bind` | `127.0.0.1` | address to listen on |
| `--fsync` | `everysec` | `always` (one fsync per event-loop round, before any reply), `everysec` or `no`, as in Redis's `appendfsync` |
| `--cache-mb` | `64` | block cache size |

### Use it as a library

```java
// import io.github.surya_8143.lsmkv.*;  import io.github.surya_8143.lsmkv.wal.SyncPolicy;
static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }

try (LsmStore store = LsmStore.open(Path.of("data"), Options.builder()
        .syncPolicy(SyncPolicy.EVERY_WRITE)   // or SyncPolicy.periodic(Duration.ofSeconds(1)), SyncPolicy.NONE
        .build())) {
    store.put(bytes("user:1"), bytes("Ada"));
    store.write(new WriteBatch().put(bytes("user:2"), bytes("Grace")).delete(bytes("user:1")));  // atomic
    byte[] grace = store.get(bytes("user:2"));                          // null if absent
    try (KvIterator it = store.scan(bytes("user:"), bytes("user;"))) {   // [start, end), in key order
        while (it.hasNext()) {
            KvEntry e = it.next();
            System.out.println(new String(e.key(), StandardCharsets.UTF_8) + " = " + new String(e.value(), StandardCharsets.UTF_8));
        }
    }
}
```

Keys and values are byte arrays, ordered as unsigned bytes. Install the jar into your local Maven repository with `./mvnw -B install -DskipTests` and depend on `io.github.surya-8143:lsm-kv-core:1.0.0`.

### Inspect a store

```
java -jar core/target/lsm-kv-core-1.0.0.jar stats <store dir>
java -jar core/target/lsm-kv-core-1.0.0.jar dump-manifest <store dir>
java -jar core/target/lsm-kv-core-1.0.0.jar dump-sst <store dir>/000005.sst
```

`stats` prints each level's files, bytes and key range, the logs, and the space amplification. All three only read: none of them opens the store, so they replay no log and start no compaction.

## Features and commands

- **Store:** put, get, delete, atomic write batches, ordered range scans (weakly consistent, never torn), three sync policies, leveled or universal compaction, Bloom filters, block cache, write stalls, sticky background errors, offline inspection tools.
- **Server commands:** `GET`, `SET` (`NX`/`XX`), `DEL`, `EXISTS`, `MGET`, `MSET`, `RANGE start end [LIMIT n]` (an ordered scan; `-` and `+` mean unbounded), `PING`, `ECHO`, `INFO` (server, stats and storage sections), `QUIT`, plus enough of `COMMAND`, `CONFIG GET` and `CLIENT` for `redis-benchmark` and Jedis.
- **Server behaviour:** pipelining; backpressure (a client that doesn't read its replies is paused at 32 MiB of unsent output and closed at 256 MiB); `MGET`/`RANGE` replies capped at 256 MiB; protocol errors answered like Redis, then the connection closed.

## Benchmarks

Measured on a laptop: Intel i5-1235U, 16 GB RAM, NVMe SSD, Windows 11, JDK 25. Each configuration ran three times, and the median is shown. The method, the machine, the caveats and every raw table are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/throughput-dark.png">
  <img alt="Operations per second for nine workloads on one thread: LSM-KV, RocksDB, Bitcask and an in-memory map" src="docs/img/throughput.png">
</picture>

1M keys of 16 bytes with 100-byte values, operations per second on one thread:

| Workload | LSM-KV | RocksDB (via JNI) | Bitcask | In-memory map |
|---|---|---|---|---|
| `fillrandom` | 147,204 | 192,430 | 268,767 | 539,723 |
| `overwrite` | 125,883 | 158,276 | 273,339 | 408,885 |
| `readrandom` | 319,378 | 188,979 | 226,685 | 523,533 |
| `readmissing` | 2,131,850 | 1,268,644 | 1,862,441 | 429,109 |
| `scan100` | 43,292 | 18,829 | (no order) | 169,344 |
| `mixed90` | 223,237 | 153,898 | 204,456 | 463,671 |

- **The data fits in RAM**, so this measures the software path, not the SSD.
- **RocksDB pays a fixed cost per call** for crossing from Java into C++. That favours LSM-KV, most of all on reads and scans.
- **Runs varied by about 23%**, so smaller differences are ties.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/sync-dark.png">
  <img alt="Overwrites per second under sync none, periodic and every at 1, 4 and 8 threads" src="docs/img/sync.png">
</picture>

**Durable writes:** with an fsync before every acknowledgement, group commit takes LSM-KV from 1.4k writes/s on one thread to 11.2k on eight, level with RocksDB (10.8k). Bitcask, with no group commit, stays near 1–2.5k. Without fsync, LSM-KV's writes don't scale with threads (one writer at a time); RocksDB's do.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/amplification-dark.png">
  <img alt="Write amplification for fillrandom and overwrite, and space amplification after overwrite" src="docs/img/amplification.png">
</picture>

**Amplification:**
- Bitcask writes each byte once, but its file grows with every overwrite (1.75× after 500k).
- The LSM-trees rewrite data to keep space near 1.1× and keys sorted.
- Universal compaction cuts LSM-KV's write amplification by a quarter.

**Against Redis** through `redis-benchmark` (WSL2, 50 clients, pipeline 16, median of 3 runs; [details](docs/BENCHMARKS.md#against-redis-through-redis-benchmark-phase-68)):

| | Redis 7.0 | LSM-KV | |
|---|---|---|---|
| SET, `appendfsync everysec` / `--fsync everysec` | 690k req/s | 362k req/s | 0.52× |
| GET | 1.28M req/s | 539k req/s | 0.42× |
| SET, `appendfsync always` / `--fsync always` | 214k req/s | 162k req/s | 0.75× |

Redis keeps everything in memory. LSM-KV keeps its data on disk behind a 64 MiB cache, so it can hold far more than RAM. The gap is smallest when both must wait for the disk.

## Correctness and testing

522 unit and 29 integration tests run on every build on Linux and Windows, with a JaCoCo gate (line coverage 93%). A nightly job runs the larger sizes. Details: [docs/TESTING.md](docs/TESTING.md).

- **Model-based:** random sequences of puts, deletes, batches, scans, flushes, compactions and reopens must behave exactly like a `TreeMap`, under 24 configurations (jqwik, with shrinking).
- **Process crashes:** a child JVM writes and acknowledges; the test kills it (`SIGKILL` / `TerminateProcess`) or halts it at an injected crash point, reopens the store, and checks that every acknowledged write survived and nothing else appeared.
- **Power loss:** a fault-injecting file system drops everything not fsynced, including directory entries, then the store must recover to what its sync policy promised. This found a real bug: a compaction's new tables could vanish because their directory entry wasn't fsynced before the MANIFEST named them.
- **Layout invariants:** every MANIFEST the store commits is read back from disk and checked.
- **Concurrency:** writers, readers and scanners run during constant flushes and compactions; values never go backwards and scans stay sorted.
- **Raft:** a deterministic simulator runs whole clusters in one thread, 100 seeds per build and 10,000 nightly. It injects crashes, partitions and lost, delayed, duplicated and reordered messages, and checks Election Safety, Log Matching, Leader Completeness, State Machine Safety and linearizable reads after every step. Any failure replays from its seed. Scenario tests replay the classic cases by hand, including the Raft paper's Figure 8.
- **Server:** the RESP parser is fuzzed across random TCP splits, and the server is tested with a real client (Jedis), 200 concurrent clients, 10,000-command pipelines, clients that never read, and kill-and-restart under each fsync mode.

## Design decisions

Each is argued, with the alternatives, in [docs/DESIGN.md](docs/DESIGN.md):

- a skip list rather than a tree for the memtable, so readers need no lock;
- group commit in the write queue, and again per event-loop round in the server;
- a MANIFEST rewritten and renamed atomically rather than an edit log;
- reference-counted versions so compaction never deletes a file a reader still uses;
- leveled compaction by default, universal as an option, both measured;
- one event-loop thread with backpressure, rather than a thread per connection;
- Raft as a pure state machine with no threads, clocks or I/O (as in etcd), so a simulator can test it deterministically.

## Limitations and future work

- Single node until `v1.1`. The Raft core is built and tested, but the server doesn't use it yet.
- The server runs every command on one thread; a block-cache miss stalls all clients for one disk read.
- No TTLs, transactions (`MULTI`), pub/sub or RESP3; no authentication or TLS (the server binds to localhost by default).
- No compression, no snapshots or point-in-time reads, no key-value separation for large values.
- One background thread does all flushes and compactions, so a long compaction delays the next flush (as in LevelDB).
- Writes don't get faster with more threads: one writer at a time keeps memtable reads lock-free. RocksDB's concurrent memtable inserts are the fix.
- On Windows the JDK serializes positional reads on a file channel, and each table has one channel, so concurrent block-cache misses on the same table queue up. A small pool of channels per table would remove that.

## Project structure

```
core/      the store and the server; no runtime dependencies
  memtable/  wal/  sstable/  bloom/  cache/  iterator/  version/  compaction/
  server/    RESP parser, commands, event loop
  raft/      the Raft core: elections, replication, ReadIndex (no I/O)
  cli/       server, stats, dump-manifest, dump-sst
  env/       file-system abstraction (fault injection plugs in here)
bench/     DbBench, JMH micro-benchmarks, baselines: RocksDB, Bitcask, an in-memory map
scripts/   benchmark runners (Windows and WSL) and the chart script
docs/      DESIGN, FORMATS, TESTING, BENCHMARKS
```

## References

- [LevelDB implementation notes](https://github.com/google/leveldb/blob/main/doc/impl.md) and source
- [RocksDB wiki](https://github.com/facebook/rocksdb/wiki), especially the compaction and write-ahead log pages
- [mini-lsm](https://skyzh.github.io/mini-lsm/), a course on building an LSM-tree
- [Bitcask: A Log-Structured Hash Table for Fast Key/Value Data](https://riak.com/assets/bitcask-intro.pdf)
- [Redis serialization protocol specification](https://redis.io/docs/latest/develop/reference/protocol-spec/)
- [In Search of an Understandable Consensus Algorithm (Raft)](https://raft.github.io/raft.pdf), [etcd/raft](https://github.com/etcd-io/raft) and [MIT 6.5840](https://pdos.csail.mit.edu/6.824/), for the Raft core and `v1.1`

## License

[MIT](LICENSE)
