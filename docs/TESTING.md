# Testing

`.\mvnw.cmd -B verify` (or `./mvnw -B verify`) runs everything below at build-sized settings. `-Pstress` runs the nightly sizes. Every randomized test prints or records its seed so a failure can be replayed.

| Kind | What it proves | Where | Per build | Nightly |
|---|---|---|---|---|
| Unit | Each component in isolation | `*Test` next to each package | always | always |
| Model-based | The store behaves exactly like a `TreeMap`, under every combination of Bloom on/off × cache on/off × restart interval 1/16 | `LsmStoreOracleTest`, `testkit/OracleModel` | 1,000 sequences | 50,000 |
| Read-path I/O | Absent keys read no data blocks (only false positives do); a hot key is read from disk once; theoretical false-positive rates hold | `BloomReadTest`, `BlockCacheTest`, `BloomFilterTest` (with `testkit/CountingEnv`) | always | always |
| Reference models | The LRU matches `LinkedHashMap(accessOrder = true)`; Murmur3 matches Guava on 10k inputs; the loser tree merges like the heap with log₂k comparisons | `LruCacheTest`, `Murmur3Test`, `LoserTreeTest` | always | always |
| Format / corruption | Every truncation and byte flip is detected, never misread | `LogTest`, `FramedRecordTest`, `WriteBatchCodingTest` | always | always |
| Process crash | No acknowledged write lost, no phantom write | `DurabilityCrashIT`, `testkit/CrashHarness` | 25 rounds | 500 |
| Crash mid-flush | Every flush step and the MANIFEST rename are crash-safe; recovery leaves no debris and is idempotent | `FlushCrashPointIT` | 3 points × 4 rounds + 1 | same |
| Power loss | Each sync policy keeps what it promises | `PowerLossTest`, `GroupCommitTest`, `WalFailureTest` | always | always |

## Model-based testing (the oracle)

[`OracleModel`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/OracleModel.java) generates random sequences of `Put`, `Delete`, `Get`, `Scan(start, end, limit)`, `Batch`, `Reopen` and `Flush` over a 200-key space. Each sequence also draws one of 8 store configurations, so every combination of Bloom filters, block cache and restart interval is exercised in every build. The key space mixes `k%03d` strings, prefixes like `k1`/`k10`, big-endian integers with the high bit set, and `0x00`/`0xFF`. Every operation is mirrored into a `TreeMap` with unsigned byte order, and every read must agree.

jqwik shrinks a failing sequence to a minimal one. `OracleModelTest` checks the oracle itself: planted bugs (a lost delete, an unbounded scan, a dropped batch) must be caught.

Run one property with its statistics shown:
```
.\mvnw.cmd -B -pl core test "-Dtest=LsmStoreOracleTest" "-Djqwik.reporting.onlyfailures=false"
```

## Crash testing

A child JVM ([`CrashWriterMain`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/CrashWriterMain.java)) writes `key(i) → value(i)` with `EveryWrite` and prints `ACK i` after each put returns. [`CrashHarness`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/CrashHarness.java) stops it in one of two ways:
- kills it 50–800 ms after it is ready (`destroyForcibly`: `SIGKILL` on Linux, `TerminateProcess` on Windows);
- or starts it with `-Dlsmkv.crashpoint=wal.after-append|wal.after-sync` and a random skip count, so [`CrashPoints`](../core/src/main/java/io/github/surya_8143/lsmkv/testing/CrashPoints.java) calls `Runtime.halt(77)` at that exact line.

The harness then reopens the directory and checks:
- every acknowledged key has its exact value;
- the keys present form a gap-free prefix;
- at most the one in-flight write appears beyond the last acknowledgement.

`CrashHarnessTest` proves the verifier rejects lost, wrong, missing and phantom keys. Replay a failure with `-Dlsmkv.crash.seed=<seed>`, which is printed at the start of each run.

The writer uses a 4 KiB memtable, so it flushes every few writes and kills land mid-flush too. The crash points are:
- `wal.after-append`, `wal.after-sync`;
- `flush.after-table-write`, `flush.after-manifest`;
- `manifest.after-tmp-write`.

A MANIFEST crash point can fire inside the child's own recovery, before it acknowledges anything; the harness treats that as a crash during recovery and verifies the next recovery. `FlushCrashPointIT` additionally checks the files after every crash:
- no orphan `.sst`;
- no `MANIFEST.tmp`;
- every table the MANIFEST names exists;
- a second recovery gives the same result.

## Why kill -9 isn't enough: power-loss simulation

A killed process leaves its writes in the OS page cache, so crash tests can't tell whether data was fsynced. [`FaultInjectionEnv`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/FaultInjectionEnv.java) wraps the real file system and records, per file, how many bytes were synced and whether its creation was made durable with a directory fsync. `simulatePowerLoss()` then does what a power cut does:
- invalidates every open handle;
- deletes files that were never made durable;
- cuts the rest back to their synced length, optionally keeping a random prefix of the unsynced bytes, which produces torn records.

`fakeSync` makes "durable" writes nearly free, so these tests run fast. As a check, removing the directory fsync from `LsmStore.open` makes every power-loss test fail. The simulation also injects write and fsync failures (`failAfterBytes`, `failSyncs`).

Simplifications: renames, deletes and truncations are durable immediately, and unsynced data is lost as a prefix; real write-back can persist later pages first, and zero-filled tails are tested separately in `LogTest`.
