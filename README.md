# LSM-KV

A crash-safe, persistent key-value store built from scratch in Java 25 on a log-structured merge-tree, the design behind LevelDB, RocksDB and Cassandra. It has no runtime dependencies.

> **Status: work in progress.** The storage engine is being built in phases.

## Status

| Milestone | What it adds | State |
|---|---|---|
| Phase 1 | Hand-written skip-list memtable, the full `KvStore` API in memory, model-based tests against `TreeMap` | done |
| Phase 2 | Write-ahead log with group commit and three sync policies; kill-and-recover and simulated power-loss tests | done |
| `v0.1` | SSTables, flush, MANIFEST and crash-safe recovery: a persistent single-node store | done |
| Phase 4 | Bloom filters (16× faster absent-key lookups), sharded LRU block cache, loser-tree merge | done |
| `v0.2` | Leveled compaction (universal as an option), background flush and compaction with write stalls, lock-free memtable reads, write/space amplification metrics | done |
| `v1.0` | Redis-protocol server, benchmarks, documentation | next |
| `v1.1` | 3-node replication with a from-scratch Raft implementation | planned |

## Build

Requires JDK 25. The Maven Wrapper downloads Maven itself.

```
./mvnw -B verify        # Bash
.\mvnw.cmd -B verify    # PowerShell
```

## Run the server

The store speaks the Redis protocol (RESP2), so `redis-cli`, `redis-benchmark` and Redis client libraries work unchanged:

```
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar server --dir data --fsync always
redis-cli -p 6380 set hello world
redis-cli -p 6380 get hello
```

| Flag | Default | Meaning |
|---|---|---|
| `--dir` | `data` | store directory |
| `--port` | `6380` | TCP port (`0` picks a free one) |
| `--bind` | `127.0.0.1` | address to listen on |
| `--fsync` | `everysec` | `always` (one fsync per event-loop round, before any reply), `everysec` or `no`, as in Redis's `appendfsync` |
| `--cache-mb` | `64` | block cache size |

Commands: `GET`, `SET` (`NX`/`XX`), `DEL`, `EXISTS`, `MGET`, `MSET`, `RANGE start end [LIMIT n]` (an ordered scan; `-` and `+` mean unbounded), `PING`, `ECHO`, `INFO`, `QUIT`. The design: [docs/DESIGN.md §7](docs/DESIGN.md#7-the-server-resp-on-one-event-loop).

## Inspect a store

```
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar stats <store dir>
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar dump-manifest <store dir>
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar dump-sst <store dir>/000005.sst
```

`stats` prints each level's files, bytes and key range, the logs, and the tables' space amplification (table bytes over the bytes a full scan returns). All three commands only read: none of them opens the store, so they replay no log and start no compaction.

## Compaction styles

`Options.compactionStyle` picks the trade-off. Measured at 1M keys with 2M random overwrites ([details](docs/BENCHMARKS.md#leveled-vs-universal-compaction-phase-56)):

| Style | Write amplification | Space amplification (mean) | Tables probed per lookup |
|---|---|---|---|
| `LEVELED` (default) | 7.2 | 1.11 | 1.6 |
| `UNIVERSAL` | 3.7 | 1.35 | 3.7 |

Formats: [docs/FORMATS.md](docs/FORMATS.md). Design: [docs/DESIGN.md](docs/DESIGN.md). Tests: [docs/TESTING.md](docs/TESTING.md). Benchmarks: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## License

[MIT](LICENSE)
