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
| `v0.2` | Leveled compaction, background flush and compaction, lock-free memtable reads | next |
| `v1.0` | Redis-protocol server, benchmarks, documentation | planned |
| `v1.1` | 3-node replication with a from-scratch Raft implementation | planned |

## Build

Requires JDK 25. The Maven Wrapper downloads Maven itself.

```
./mvnw -B verify        # Bash
.\mvnw.cmd -B verify    # PowerShell
```

## Inspect a store

```
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar stats <store dir>
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar dump-manifest <store dir>
java -jar core/target/lsm-kv-core-0.1.0-SNAPSHOT.jar dump-sst <store dir>/000005.sst
```

`stats` prints each level's files, bytes and key range, the logs, and the tables' space amplification (table bytes over the bytes a full scan returns). All three commands only read: none of them opens the store, so they replay no log and start no compaction.

Formats: [docs/FORMATS.md](docs/FORMATS.md). Design: [docs/DESIGN.md](docs/DESIGN.md). Tests: [docs/TESTING.md](docs/TESTING.md).

## License

[MIT](LICENSE)
