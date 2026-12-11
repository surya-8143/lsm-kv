# LSM-KV

A crash-safe, persistent key-value store built from scratch in Java 25 on a log-structured merge-tree, the design behind LevelDB, RocksDB and Cassandra. It has no runtime dependencies.

> **Status: work in progress.** The project skeleton is in place, and the storage engine is being built in phases.

## Build

Requires JDK 25. The Maven Wrapper downloads Maven itself.

```
./mvnw -B verify        # Bash
.\mvnw.cmd -B verify    # PowerShell
```

## License

[MIT](LICENSE)
