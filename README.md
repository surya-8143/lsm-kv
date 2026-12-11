# LSM-KV

A crash-safe, persistent key-value store built from scratch in Java 25 on a log-structured merge-tree, the design behind LevelDB, RocksDB and Cassandra. It has no runtime dependencies.

> **Status: work in progress.** The storage engine is being built in phases.

## Status

| Milestone | What it adds | State |
|---|---|---|
| Phase 1 | Hand-written skip-list memtable, the full `KvStore` API in memory, model-based tests against `TreeMap` | done |
| Phase 2 | Write-ahead log with group commit and three sync policies; kill-and-recover and simulated power-loss tests | done |
| `v0.1` | SSTables, flush, MANIFEST and recovery: a persistent single-node store | next |
| `v0.2` | Bloom filters, block cache, leveled compaction, concurrency | planned |
| `v1.0` | Redis-protocol server, benchmarks, documentation | planned |
| `v1.1` | 3-node replication with a from-scratch Raft implementation | planned |

## Build

Requires JDK 25. The Maven Wrapper downloads Maven itself.

```
./mvnw -B verify        # Bash
.\mvnw.cmd -B verify    # PowerShell
```

## License

[MIT](LICENSE)
