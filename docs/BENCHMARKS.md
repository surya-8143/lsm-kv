# Benchmarks

Every number here comes from a run on the machine below, with the exact command shown. Raw JMH output is kept in `bench-results/` (git-ignored).

## Machine and method

| | |
|---|---|
| CPU | Intel Core i5-1235U: 2 performance cores (4 threads) + 8 efficiency cores, 12 MB L3 |
| RAM | 16 GB |
| Disk | SK hynix BC711, 512 GB NVMe SSD |
| OS | Windows 11 Home, NTFS |
| JDK | Eclipse Temurin 25.0.5.1+2 LTS |
| Harness | JMH 1.37 |
| Power | On AC; Windows "Balanced" power plan |

**Power mode.** Windows 11 puts a power *mode* (Best power efficiency, Balanced, Best performance) on top of the power plan, and it caps CPU frequency. It wasn't recorded before 2026-12-13. On that day it was "Best power efficiency" on AC, and the earlier phases probably ran in that mode too, so their absolute numbers are likely low. Comparisons inside one section were run back to back and stay valid. From Phase 6 on, `scripts/bench-all.ps1` reads the mode from the registry, writes it next to the results, and refuses to produce headline numbers unless it is "Best performance".

**Pinning to performance cores.** On this hybrid CPU, a JMH fork scheduled on an efficiency core runs much slower than one on a performance core. In the first run, forks of the same benchmark differed by up to 40%. Benchmarks are therefore pinned to logical CPUs 0-3, the performance cores (Windows reports efficiency class 1 for them). Forked JVMs inherit the affinity:

```
cmd /c start "" /b /wait /affinity F java -jar bench/target/bench.jar <Benchmark> -gc true
```

Build the jar first with `.\mvnw.cmd -B -Pbench-jar package -DskipTests`.

## Memtable data structure: `SkipListBench`

**Question:** how does the hand-written `SkipList` compare with the JDK's `TreeMap` (a red-black tree) and `ConcurrentSkipListMap`?

**Setup:**
- 1,000,000 random 16-byte keys (seed 42) and 16-byte values; every structure uses `Arrays.compareUnsigned`.
- `put`: fill an empty structure with all keys in random order; score = time per insert. Each iteration is one full fill (`SingleShotTime`, 5 warmup + 10 measured).
- `get`: look up existing keys, in a second random order, in a full structure; score = time per lookup (`AverageTime`, 3 × 2 s warmup + 5 × 2 s measured).
- 3 forks with `-Xms4g -Xmx4g`, `-gc true`, pinned to the performance cores; one thread.
- Errors are JMH's 99.9% confidence intervals.

**Results (2026-12-11):**

| ns/op | `SkipList` (ours) | `TreeMap` | `ConcurrentSkipListMap` |
|---|---|---|---|
| put | 3,440 ± 334 | **1,698** ± 155 | 2,919 ± 141 |
| get | 5,149 ± 1,732 | **1,948** ± 386 | 3,503 ± 419 |
| put, relative to `TreeMap` | 2.0× | 1.0× | 1.7× |
| get, relative to `TreeMap` | 2.6× | 1.0× | 1.8× |

Our `get` has the widest interval: fork 2 averaged 6.4 µs while forks 1 and 3 averaged 4.7 and 4.3 µs.

**Interpretation.** The hand-written skip list is the slowest of the three at this size, and the reason is memory latency rather than instruction count:
- 1M entries occupy about 80 MB (per entry: a 24 B node object, a ~24 B `Node[]` pointer array and a 32 B key array). That is far more than the 12 MB L3 cache, so almost every pointer hop is a DRAM access of about 100 ns. A lookup costs roughly (number of dependent loads) × 100 ns.
- A balanced tree visits about log₂ n ≈ 20 nodes and loads 2 objects per visit (node, key): about 40 dependent misses, which matches `TreeMap`'s ~2 µs.
- A skip list with p = 1/4 visits about (1/p)·log₄ n ≈ 40 nodes. Ours keeps the forward pointers in a separate `Node[]` object, so each hop loads node → pointer array → next node → key: roughly 3 misses per visit, which matches ~5 µs.
- LevelDB avoids the extra indirection: a node's pointer tower is part of the node itself, and the node is allocated in an arena right after its key, so a hop usually touches adjacent memory. A Java object can't embed a variable-length array, so our layout costs one extra load per hop.

**What it means for the store.** A real memtable is 4 MiB: about 30k entries of 100-byte values, which mostly fit in L2 and L3, so the gap measured at 1M keys (about 80 MB) overstates the in-store cost. Durable writes are also dominated by `fsync` (milliseconds), not microseconds of memtable work. The skip list is kept because it enables lock-free reads with a single writer (Phase 5), which a red-black tree does not. [Memtable read scaling](#memtable-read-scaling-phase-54) measures that benefit.

**Methodology note.** The first run used no GC between iterations, 2 forks and no pinning. The skip list's `put` iterations drifted from 2.3 µs to 4.7 µs within a fork (garbage from earlier fills piling up), and forks disagreed by up to 40%. Adding `-gc true`, pinning and a third fork removed the drift and cut the `put` error from ±24% to ±10% for the skip list and from ±12% to ±5% for `ConcurrentSkipListMap`; `TreeMap`'s stayed below ±10% (±6% → ±9%). The ranking of the three structures was the same in both runs.

JMH 1.37 prints `sun.misc.Unsafe` deprecation warnings on JDK 25; they come from JMH itself and don't affect the results.

## The cost of durability: `DbBench fillrandom` (Phase 2)

**Question:** what does each sync policy cost, and how much does group commit recover?

**Setup:**
- Random 16-byte keys, 100-byte values; the store is the Phase 2 `LsmStore` (WAL plus memtable, no tables yet).
- Each run is a fresh directory on NTFS (`D:`), after a warm-up run of 10% of the operations.
- Per-operation latency is recorded in HdrHistogram. Threads are not pinned, because 16 writer threads exceed the 4 performance-core threads.
- One run per configuration; Phase 6 repeats these with medians of 3.

```
java -cp bench/target/bench.jar io.github.surya_8143.lsmkv.bench.DbBench --workload fillrandom \
     --num 100000 --threads 1,4,16 --value-size 100 --sync every --out bench-results/fillrandom.csv
```

**Durable writes (`--sync every`, 100k puts, 2026-12-11):**

| Threads | ops/s | Writes per fsync | p50 | p99 | p99.9 |
|---|---|---|---|---|---|
| 1 | 554 | 1.0 | 2.27 ms | 3.48 ms | 5.62 ms |
| 4 | 1,380 | 2.5 | 2.63 ms | 6.48 ms | 8.65 ms |
| 16 | 3,104 | 8.5 | 5.39 ms | 7.15 ms | 9.99 ms |

Group commit turns 16 concurrent writers into 8.5 writes per fsync and 5.6× the throughput of one writer. Latency rises with threads because each writer waits for the group ahead of it, then for its own group's fsync.

**Fsync latency depends on the run.** A 10,000-put single-thread run measured p50 0.49 ms (1,926 ops/s), against 2.27 ms over 100,000 puts. Per-sync cost grew as the log grew to about 14 MB in one session. Likely causes are NTFS metadata updates on each file extension, or the SSD's write cache filling. In Phase 3 the log rotates at the 4 MiB memtable size, and this will be re-measured there.

**Unsynced writes (1M puts, 2026-12-11):**

| Policy | 1 thread | 4 threads | 16 threads |
|---|---|---|---|
| `none` | 223,530 ops/s (p50 3.5 µs) | 114,053 ops/s | 90,746 ops/s |
| `periodic` (1 s) | 173,863 ops/s (p50 3.9 µs) | 105,602 ops/s | 100,565 ops/s |

Without fsync there is no I/O to share, so group commit is pure coordination cost: every write passes through one leader, and throughput falls as threads are added. `periodic` and `none` are equivalent apart from 5–9 background syncs per run. The 100k-put versions of these runs lasted under a second and varied by ±40% between configurations, which is too short to trust, so the 1M-put runs are reported. All runs show a few maximum latencies of 15–50 ms, consistent with JIT compilation or GC pauses; Phase 6 adds GC logging to attribute them.

### Phase 3 rerun: with flushes and log rotation (2026-12-11)

Same command and machine. The store now flushes the 4 MiB memtable to a level-0 table and starts a new log each time.

| Configuration | Phase 2 | Phase 3 |
|---|---|---|
| `every`, 1 thread, 100k | 554 ops/s, p50 2.27 ms | 626 ops/s, p50 2.01 ms |
| `every`, 16 threads, 100k | 3,104 ops/s (8.5 writes/fsync) | 3,319 ops/s (8.5 writes/fsync) |
| `none`, 1 thread, 1M | 223,530 ops/s, p50 3.5 µs | 284,503 ops/s, p50 2.3 µs |

- **Fsync cost is not about log size.** Rotating the log at about 4 MB did not bring single-writer fsync back to the 0.5 ms seen in a 10k-put run. Log size alone doesn't explain why sustained runs pay about 2 ms per fsync, and the cause is still open; the likeliest candidate is the drive's behavior under a long stream of flush commands.
- **Unsynced writes got faster although each flush now writes a table.** In Phase 2 the memtable grew to a million entries; now it stays at about 4 MiB, so the skip list is shallower and mostly cache-resident. The flushes run on the writer's thread and show up as the 29 ms maximum latency.

## Reads: Bloom filters, block cache, block layout (Phase 4)

**Setup:**
- 1,000,000 keys (`k%015d` of even numbers), 100-byte values, written in random order. Every flushed table therefore spans the whole key range: about 45 overlapping level-0 tables, since there is no compaction until Phase 5.
- Reopen (cold cache), warm up with 20k reads, then measure 200k operations on one thread.
- Pinned to the performance cores. The defaults are 10 Bloom bits/key, a 64 MiB cache, 4 KiB blocks and restart interval 16.
- `--threads`, `--sync`, `--bloom-bits`, `--cache-mb`, `--block-size` and `--restart-interval` take lists, and **each comparison below ran in a single JVM session**. Run-to-run variation on this laptop is ±15–30%: the default `readrandom` configuration measured 46.7k, 34.3k and 45.3k ops/s in three sessions. So compare rows within a table, not across tables.

```
java -cp bench/target/bench.jar io.github.surya_8143.lsmkv.bench.DbBench --num 1000000 --reads 200000 \
     --workload readmissing --bloom-bits 0,10 --cache-mb 64
```

**Bloom filters, absent keys (`readmissing`):**

| Filter | ops/s | p50 | p99 | Block reads per lookup | Filter negatives per lookup |
|---|---|---|---|---|---|
| none | 2,814 | 240 µs | 1.56 ms | 17.00 | — |
| 10 bits/key | **46,255** | 12.8 µs | 101 µs | **0.13** | 44.6 |

- Each absent key falls inside the range of all ~45 tables. Without filters, each table costs a block lookup: 45 lookups, of which 62% hit the cache, leaving 17 reads from disk.
- With filters, 44.6 of 45 tables are skipped outright. The remaining 0.36 per lookup are false positives (0.8%), mostly served from the cache.
- Result: 16× the throughput for 1.25 MB of filters (1.1% of table bytes).

**Block cache, skewed reads (`readhot`: 90% of reads go to 1% of the keys):**

| Cache | ops/s | p50 | Hit rate | Block reads per lookup |
|---|---|---|---|---|
| 0 | 46,741 | 16.7 µs | — | 1.19 |
| 8 MiB | 78,979 | 8.6 µs | 90.7% | 0.11 |
| 64 MiB | **86,977** | 7.9 µs | 94.5% | 0.07 |

The 110 MB of tables fit in the OS page cache, so a "disk" read here is really a system call, a copy, a CRC check and a block decode. The block cache skips all four, which makes even 8 MiB worth 1.7×.

**Block size (`readrandom`):**

| Block size | ops/s | p50 | Cache hit | Table bytes |
|---|---|---|---|---|
| 1 KiB | **49,020** | 14.4 µs | 57.7% | 113.3 MB |
| 4 KiB | 34,273 | 18.6 µs | 64.2% | 110.3 MB |
| 16 KiB | 35,648 | 17.4 µs | 62.2% | 109.3 MB |

Smaller blocks mean less to read, checksum and decode per point lookup, so they won here. Bigger blocks have a smaller index and suit scans, and they compress better once compression exists. 4 KiB stays the default, as in LevelDB, because the 4 KiB vs 16 KiB difference is within noise.

**Restart interval (`readrandom`, 4 KiB blocks):**

| Interval | ops/s | p50 | Cache hit | Table bytes |
|---|---|---|---|---|
| 1 (no prefix compression) | 35,565 | 20.4 µs | 55.0% | 126.4 MB |
| 16 | **45,294** | 14.3 µs | 64.9% | 110.3 MB |

Prefix compression shrinks the tables by 12.8%. It also *speeds up* reads, because more entries fit per block, so the same 64 MiB cache covers more of the data (64.9% vs 55.0% hits).

**Scans (`scan100`: 100 consecutive entries from a random start):** 3,125 ops/s, p50 223 µs, 18.1 block reads per scan. The merge has to open and position an iterator in every one of the ~45 overlapping level-0 tables. This is the cost Phase 5's compaction removes.

## Micro-benchmarks (JMH, Phase 4)

Pinned to the performance cores, 2 forks, 3 × 1 s warm-up + 5 × 1 s measurement. Errors are 99.9% confidence intervals, and they were wide (±20–50%) on this laptop.

| Benchmark | Result |
|---|---|
| Murmur3-128, 16 / 100 / 1024 bytes | 34 ± 33 / 62 ± 8 / 548 ± 114 ns |
| `mightContain`, 1M-key filter (1.2 MiB), present / absent | 233 ± 94 / 125 ± 84 ns |
| k-way merge, ns per entry, heap vs loser tree, k = 2 | 215 ± 47 vs **135** ± 18 |
| k = 4 | 333 ± 119 vs **203** ± 14 |
| k = 8 | 363 ± 44 vs **216** ± 55 |
| k = 16 | **214** ± 69 vs 239 ± 101 |
| k = 32 | 502 ± 42 vs **248** ± 117 |
| k = 64 | 308 ± 134 vs **208** ± 54 |

The loser tree makes exactly log₂k comparisons per advance against about 1.9 × log₂k for the heap; this is counted deterministically in `LoserTreeTest`. It was faster at 5 of 6 values of k, so it is the default.

## Memtable read scaling (Phase 5.4)

`MemTableReadScalingBench`: 1, 4 or 8 reader threads `get` random keys from a 100,000-key memtable while one writer thread overwrites random keys, so the structure doesn't change during the run. Throughput in millions of operations per second (summed over a group's readers), 2 forks, 3 × 2 s warm-up + 5 × 2 s measurement, `-gc true`, ± 99.9% confidence interval. Not pinned: the 9 threads of the largest group don't fit on the 4 performance-core threads, so readers also run on efficiency cores.

- **before**: the Phase 2–4 design, a `ReentrantReadWriteLock` around a skip list with plain `Node[]` pointers (measured on the commit before the change).
- **after, locked**: the same lock around the new skip list with volatile pointers.
- **after, lock-free**: no lock; readers follow volatile pointers while the writer publishes (Phase 5.4).

| Readers | before: readers | before: writer | after, locked: readers | after, locked: writer | after, lock-free: readers | after, lock-free: writer |
|---|---|---|---|---|---|---|
| 1 | 0.013 ± 0.013 | 0.303 ± 0.162 | 0.009 ± 0.006 | 0.299 ± 0.130 | **0.613** ± 0.119 | **0.556** ± 0.104 |
| 4 | 0.195 ± 0.081 | 0.230 ± 0.209 | 0.198 ± 0.038 | 0.331 ± 0.109 | **2.577** ± 0.204 | **0.554** ± 0.049 |
| 8 | 1.089 ± 0.085 | 0.034 ± 0.010 | 1.101 ± 0.089 | 0.202 ± 0.025 | **4.904** ± 0.188 | **0.487** ± 0.042 |

**Interpretation.**
- Lock-free reads scale almost linearly: about 0.61–0.64 M lookups/s per reader at 1, 4 and 8 readers, so 8 readers do 8.0× the work of one. With the lock, 8 readers manage 1.1 M/s in total, 4.5× less.
- The read-write lock doesn't just add overhead, it starves whichever side is outnumbered. `ReentrantReadWriteLock` is non-fair by default: with one reader, the writer keeps re-acquiring the lock and the reader gets 9–13 thousand lookups/s, 2% of its lock-free rate. With 8 readers, the writer drops as low as 34 thousand writes/s (the writer's numbers under the lock swing widely between runs: 0.034 and 0.202). Even uncontended, every read-lock acquisition is a CAS on the lock's shared state word, so the cache line holding it bounces between cores.
- The writer gets faster too (0.49–0.56 M/s instead of 0.03–0.33), because it never waits for readers to drain.
- The volatile pointers themselves cost nothing measurable under the lock: "before" and "after, locked" agree within the error for every reader count.
- Later in the same session the laptop turned out to be running on battery with other applications busy (see the next section), so the absolute rates may be low. The comparison holds because all variants ran within the same hour and the locked control reproduced across the two runs.
- The volatile pointers live in an `AtomicReferenceArray`, which adds one load per hop (node → array object → its backing `Object[]`). Single-threaded it doesn't show: `SkipListBench` (1M keys, pinned) measured put 3,388 ± 494 ns and get 4,592 ± 936 ns, against 3,440 ± 334 and 5,149 ± 1,732 with plain `Node[]` pointers. The node, the wrapper and the array are allocated back to back, so the extra load usually hits a nearby cache line.

## Write and space amplification (Phase 5.5)

`DbBench fillrandom`, 1M random 16-byte keys with 100-byte values (116 MB of user data), `--sync none`, default options (4 MiB memtable, leveled compaction with a 10 MiB L1 and 10× per level). Write amplification counts the bytes written during the measured fill; space amplification is a full merge of the tables right after it.

| Run | Write amp | Without the log | Space amp | Table bytes |
|---|---|---|---|---|
| 1 | 6.31 | 5.19 | 1.04 | 124.7 MB |
| 2 | 6.40 | 5.27 | 1.04 | 127.7 MB |

**Interpretation.**
- The log costs 1.1 bytes per user byte (framing and varint lengths), and the flushed level-0 tables another 1.0. The remaining ~4.2 is compaction: each byte is rewritten once per level it passes through, and merging into a level 10× larger rewrites the overlapping part of that level with it.
- Space amplification is 1.04 because random keys are never overwritten: nothing is shadowed, and what's left is per-table overhead (index, Bloom filter at 10 bits per key) partly offset by prefix compression. A workload that overwrites keys or deletes them would sit higher until compaction catches up (`AmplificationTest` shows 3 copies → 3× and back to 1×).
- `Main stats <dir>` and `LsmStore.spaceUsage()` compute the same figure, and DbBench now writes `write_amp`, `write_amp_no_wal` and `space_amp` to its CSV.

**Throughput was not comparable this session.** These fills ran at 44–50k ops/s, against 284k for the same `--sync none` fill in Phase 3. Fills with compaction disabled ran at 57–62k, and the stall counters stayed at zero, so compaction is not the cause. A bisect, building each commit in a scratch worktree and running an identical 1M-key fill in the same session, found no regression:

| Commit | ops/s (warm runs) |
|---|---|
| `v0.1` (end of Phase 3) | 61,804 / 61,547 |
| `3dc30a8` (end of Phase 4) | 69,195 / 68,737 |
| `7eb3962` (scan pinning) | 67,071 / 72,599 |
| `1a253dc` (background flush) | 77,868 / 78,009 |

Phase 3's own code ran at a fifth of its recorded speed: the laptop was on battery (`Win32_Battery` status "discharging") with 71% CPU load from other applications. Throughput comparisons wait for Phase 6, which reruns everything on AC power with medians of three runs.

## Leveled vs universal compaction (Phase 5.6)

`CompactionComparison` (in `bench`) runs the same workload under both styles in one JVM and counts bytes and table probes, not time, so its numbers don't depend on the machine's speed. Default options (4 MiB memtable, 2 MiB tables, level-0 trigger 4, 10 MiB L1 growing 10× per level), `--sync none`, 16-byte keys, 100-byte values, no block cache.

1. Fill N keys in random order and wait for background work.
2. Overwrite random keys, sampling space amplification (a full merge of the tables) after each chunk, without waiting for compaction, so samples land at random points between merges.
3. Write amplification over the overwrites only, without the log (the log costs the same for both styles).
4. Flush, settle, measure space amplification again ("settled"), then 100k lookups of present keys: Bloom-filter checks ("tables probed") and data blocks read per lookup.

```
java -cp bench/target/bench.jar io.github.surya_8143.lsmkv.bench.CompactionComparison \
     --num 1000000 --overwrites 2000000 --samples 10 --gets 100000 --dir bench-data
```

| Keys / overwrites | Style | Write amp | Space amp mean / max / settled | Tables probed / get | Blocks / get | Shape after settling |
|---|---|---|---|---|---|---|
| 1M / 2M (116 MB live) | leveled | **7.22** | **1.11** / 1.13 / 1.05 | **1.61** | 1.01 | L1 5 files 10.0 MB, L2 50 files 104.0 MB, L3 4 files 7.3 MB |
| 1M / 2M | universal | **3.74** | **1.35** / 1.88 / 1.17 | **3.66** | 1.02 | L0 4 runs 135.9 MB |
| 200k / 1M (23 MB live) | leveled | 2.94 | 1.52 / 1.81 / 1.60 | 3.70 | 1.02 | L0 3, L1 5 (9.3 MB), L2 11 (21.8 MB) |
| 200k / 1M | universal | 2.46 | 1.62 / 2.24 / 1.72 | 3.01 | 1.02 | L0 4 runs 40.0 MB |

`DbBench fillrandom` of 1M keys (`--compaction leveled,universal`), measured over the fill itself:

| Style | Write amp (without the log) | Space amp | Table bytes | ops/s (on battery, see Phase 5.5) |
|---|---|---|---|---|
| leveled | 6.23 (5.10) | 1.04 | 118.5 MB | 35,601 |
| universal | 4.61 (3.48) | 1.04 | 120.5 MB | 54,408 |

**Interpretation.**
- **This is the RUM trade-off.** At 1M keys, universal compaction halves write amplification (3.74 vs 7.22) and pays for it twice. It uses more space, 1.35× on average and up to 1.88× just before a big merge, against leveled's steady 1.11×. Every lookup also checks more tables, 3.66 Bloom filters against 1.61. Leveled compaction keeps every level beyond L0 as one sorted run, so a lookup checks at most one table per level, and at most ~10% of the data is shadowed. In exchange, each byte is rewritten about once per level, merged with the overlapping part of a level 10× its size. Universal compaction only merges runs of similar size, so a byte is rewritten about once each time the run holding it doubles. That is at most log₂(data / memtable) ≈ 5 times here, with no 10× fan-out. The cost is that overwritten versions survive until the runs holding them meet.
- **Blocks read per lookup is ~1.0 for both.** The extra tables universal compaction leaves behind are rejected by their Bloom filters (1% false positives at 10 bits per key), so in practice its read penalty is CPU (hashing and filter probes), not I/O. Scans can't use Bloom filters: a range scan merges every run, so they pay the full price.
- **Space amplification swings under universal compaction.** The mean (1.35) and the settled value (1.17) understate the peak (1.88). A merge's output also coexists on disk with its inputs until they're deleted, so the transient disk peak of a full merge is about 2× the data. That is why RocksDB documents universal compaction as needing up to twice the space.
- **The small run shows leveled compaction's fixed level sizes.** With 23 MB live and a 10 MiB L1, the last level is only about twice the size of the level above it, not 10×, so up to half the data can be stale copies (mean 1.52). Leveled's ~1.11 bound needs the last level to be the largest by the full multiplier. RocksDB's `level_compaction_dynamic_level_bytes` sizes levels from the bottom up for this reason. Here, universal's write-amp advantage also shrinks to 16%, because leveled has only two levels to rewrite through.
- **The fill throughput difference (54k vs 36k ops/s) is in the expected direction** (less compaction I/O competing with the writer), but this session ran on battery with other load (see Phase 5.5), so it's indicative only. The byte and probe counts above are exact.

Implementation notes (deviations from the plan's sketch, details in `CompactionPicker` and `Compaction`):
- All runs live on level 0, newest first by file number. A merge's output takes the window's place, which is always the newest end, so file-number order stays age order.
- Outputs are not split by `targetFileSize`: a run is one table. Splitting a run would only add per-file overhead, because universal compaction never merges part of a run.
- If no window satisfies the size ratio and level 0 has reached `l0SlowdownTrigger`, the newest `runs - trigger + 2` runs are merged anyway, like RocksDB's fallback that reduces the number of sorted runs. Without it, a long tail of runs where each is much larger than all newer ones combined would stall writers at the stop trigger forever.
- Tombstones are dropped only when the window includes the oldest run (and, as always, no deeper level could hold the key).

## LSM-KV against RocksDB, Bitcask and an in-memory map (Phase 6.7)

**Stores.** Each is driven through the same `KvStore` interface by `DbBench`:

| Store | What it is | Settings matched to LSM-KV |
|---|---|---|
| LSM-KV | this project, leveled compaction | 4 MiB memtable, 10-bit Bloom filters, 64 MiB block cache, 4 KiB blocks, restart interval 16, no compression |
| RocksDB | rocksdbjni 11.8.1, called through JNI | the same: 4 MiB write buffer, 10-bit Bloom filters, 64 MiB LRU cache, 4 KiB blocks, restart interval 16, no compression, leveled compaction |
| Bitcask | [`BitcaskStore`](../bench/src/main/java/io/github/surya_8143/lsmkv/bench/baseline/BitcaskStore.java), a minimal version of Riak's design: one append-only file and an in-memory hash index | no merge, so overwrites only grow the file; no ordered scans; no group commit |
| In-memory map | `ConcurrentSkipListMap`, nothing on disk | the ceiling: what the harness itself can do |

**Method** (`scripts/bench-all.ps1`, raw output in `bench-results/v1.0-20261213-125730/`):
- **Data:** 1,000,000 keys of 16 bytes with 100-byte random values (116 MB of live data), in a fresh directory for every run.
- **Fills** (`fillseq`, `fillrandom`) time 1M puts after a warm-up in a throwaway store.
- **Every other workload** first fills 1M keys (untimed, no fsync), reopens the store so the memtable is flushed and the caches are cold, and waits for compactions to finish. Then it warms up with 50k operations and times 500k:
  - `readrandom`: gets of present keys;
  - `readmissing`: gets of absent keys inside the key range;
  - `readhot`: 90% of gets on 1% of the keys;
  - `scan100`: 100-entry range scans;
  - `overwrite`, `mixed90`, `mixed50`: puts of present keys, with 0%, 90% and 50% gets mixed in.
- **Threads** 1, 4 and 8 share one store; operations are split evenly between them.
- **Sync policy:** `none` everywhere except the sync section. There, `overwrite` times 50,000 writes after the 1M fill under `none`, `periodic` (1 s) and `every`, since an fsync per write makes 500k writes take minutes.
- **Repetitions:** each configuration ran 3 times, with the repetitions interleaved (all of rep 1, then all of rep 2, ...) so slow drift on the laptop spreads over every configuration. Tables and charts show the **median**.
- **Latency:** per-operation HdrHistogram, merged across threads. DbBench is closed-loop (each thread waits for its previous operation), so during a stall the requests that would have queued are never sent, and tail latencies are optimistic (coordinated omission).
- **Write amplification** is counted over the timed phase from each store's own counters: log + flush + compaction bytes over user bytes. **Disk amplification** is every byte in the store's directory after background work settles, over the logical live size.
- **Machine:** the laptop above, on AC in "Best performance" mode, JVM `-Xms2g -Xmx2g`, threads not pinned (8 threads need more than the 4 performance-core threads), Windows Defender real-time protection on. The code was at commit 77d84ea; only documentation was uncommitted.

**Caveats.**
- **The data fits in RAM.** 116 MB of data sits in the OS page cache after the fill, so block-cache misses are memory copies, not SSD reads. These numbers measure the software path, not the disk.
- **RocksDB pays for JNI.** Every call crosses from Java to C++ and copies its key and value, a fixed cost that is large next to a 100-byte operation. Native RocksDB would be faster than shown here.
- **Bitcask and the map have no compaction debt.** Their write throughput doesn't include any deferred work.

### Results

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/throughput-dark.png">
  <img alt="Operations per second for nine workloads on one thread: LSM-KV, RocksDB, Bitcask and an in-memory map" src="img/throughput.png">
</picture>

**Read this first: the noise.** Across all configurations, the spread between the slowest and fastest of the three runs was a median of **23%** of the median, and many configurations had one run at about half speed. The median of three discards that one run. Differences smaller than about 25% are reported here as ties.

**LSM-KV against RocksDB, one thread:**

| | LSM-KV | RocksDB | Ratio | |
|---|---|---|---|---|
| `fillrandom` | 147,204 | 192,430 | 0.77 | RocksDB faster |
| `overwrite` | 125,883 | 158,276 | 0.80 | RocksDB faster |
| `fillseq` | 230,298 | 244,241 | 0.94 | tie |
| `mixed50` | 127,852 | 137,284 | 0.93 | tie |
| `mixed90` | 223,237 | 153,898 | 1.45 | LSM-KV faster |
| `readrandom` | 319,378 | 188,979 | 1.69 | LSM-KV faster |
| `readmissing` | 2,131,850 | 1,268,644 | 1.68 | LSM-KV faster |
| `readhot` | 845,191 | 417,873 | 2.02 | LSM-KV faster |
| `scan100` | 43,292 | 18,829 | 2.30 | LSM-KV faster |

- **Reads favour LSM-KV, but JNI explains at least part of that.** Every RocksDB call crosses from Java into C++ and copies its key and its result. That is a fixed cost per call, large next to a lookup served from cache, and largest for `scan100`, which crosses for every entry. These numbers show LSM-KV is competitive with RocksDB *as a Java library*. They don't show its read path beats RocksDB's C++ one.
- **Writes favour RocksDB** by 20–23% on random fills and overwrites, with similar write amplification (6.03 vs 5.67 on `fillrandom`), so the difference is CPU per write, not I/O.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/scaling-dark.png">
  <img alt="Operations per second at 1, 4 and 8 threads for fillrandom, readrandom and mixed90" src="img/scaling.png">
</picture>

**Threads.**
- **LSM-KV's reads scale; its writes don't.**
  - Reads: `readrandom` 319k → 819k → 1.15M from 1 to 4 to 8 threads (3.6×). Memtable reads take no lock, and each read pins a version with one short critical section.
  - Writes *fall*: `fillrandom` 147k → 111k → 102k. Only one thread writes at a time: the group-commit leader appends to the log and inserts into the skip list for everyone, a design the lock-free reads depend on. With 4–8 threads, the hand-off between writers costs more than the shared log write saves when nothing is fsynced.
  - RocksDB, which can insert into its memtable from several threads at once, goes from 192k to 256k.
- **RocksDB's reads barely scale in this harness** (189k → 227k), which is suspicious. A standalone test with the same settings and 1M distinct keys scaled 5.5× (60k → 331k), with or without RocksDB's statistics. The cause isn't found, so **the multi-threaded read comparison with RocksDB is not reliable**; the one-thread table above is the fair one.
- **Bitcask's reads get slower with threads** (227k → 102k). On Windows the JDK serializes positional reads on a `FileChannel`: `FileDispatcherImpl.needsPositionLock()` is `true` there, so `read(buffer, position)` runs inside `synchronized (positionLock)`. Bitcask reads every value from one file through one channel. LSM-KV has one channel per table and serves most reads from its block cache, so it is affected less, but concurrent misses on one table still queue. Opening several channels per table would remove that on Windows.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sync-dark.png">
  <img alt="Overwrites per second under sync none, periodic and every at 1, 4 and 8 threads" src="img/sync.png">
</picture>

**Durable writes.**
- **With `sync=every`, LSM-KV and RocksDB are level:** 1,394 and 1,714 writes/s on one thread, rising to 11,172 and 10,771 at 8 threads. Both share each fsync among the threads waiting for it, about 4.5 writes per fsync at 8 threads.
- **Bitcask fsyncs each write on its own**, so it stays near 1,000–2,500 writes/s.
- **One fsync on this NVMe drive under NTFS takes about 0.6–0.7 ms** (1 / 1,394 per second).
- **`periodic` costs nothing measurable** against `none`, since it fsyncs once a second in the background.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/bloom-dark.png">
  <img alt="Gets per second with and without Bloom filters, and block reads per absent-key get" src="img/bloom.png">
</picture>

**Bloom filters.**
- **Absent keys get 8.1× faster:** 263k → 2.13M/s for LSM-KV, 5.4× for RocksDB (187k → 1.0M).
- **Block reads per absent-key get drop from 0.419 to 0.007, 98.3% fewer.** Without a filter, a miss must search one table per level; with one, it almost never reads a data block.
- **For present keys there is no measurable gain** (283k vs 232k, within the noise; block reads 0.391 vs 0.388). The key is found in the first table that holds it, so filters only skip the levels above it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/amplification-dark.png">
  <img alt="Write amplification for fillrandom and overwrite, and space amplification after overwrite" src="img/amplification.png">
</picture>

**Amplification: Bitcask against the LSM-trees.**
- **Bitcask writes each byte once** (1.13, the 13% being record framing). It is the fastest single-threaded writer here (269k `fillrandom`), and it never rewrites data. In exchange:
  - its file only grows: 1.75× the live data after 500k overwrites;
  - every key must fit in memory;
  - it has no key order, so no scans.
- **The LSM-trees rewrite data during compaction to keep space near 1.1× and keys sorted:** write amplification 5.7–8.6.
- **Universal compaction cuts LSM-KV's write amplification by 24–25%** (`fillrandom` 6.03 → 4.58, `overwrite` 6.88 → 5.15) for slightly more space (1.08 → 1.16), as measured in Phase 5.6.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/latency-dark.png">
  <img alt="p50, p99 and p99.9 latency per operation on one thread" src="img/latency.png">
</picture>

**Latency, one thread.**
- **LSM-KV's p99 is under 10 µs** for gets and puts: `readrandom` 8.8 µs, `fillrandom` 8.1 µs, `overwrite` 8.9 µs.
- **p99.9 is 34–72 µs.**
- **RocksDB's tails are about 1.5–2.2× higher through JNI.** The closed-loop caveat in the method applies.

#### Raw tables (medians of 3)

##### Operations per second, 1 thread (1M keys, 100-byte values, median of 3 runs)

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 230,298 | 244,241 | 314,230 | 1,508,440 |
| fillrandom | 147,204 | 192,430 | 268,767 | 539,723 |
| overwrite | 125,883 | 158,276 | 273,339 | 408,885 |
| readrandom | 319,378 | 188,979 | 226,685 | 523,533 |
| readmissing | 2,131,850 | 1,268,644 | 1,862,441 | 429,109 |
| readhot | 845,191 | 417,873 | 201,907 | 1,200,158 |
| scan100 | 43,292 | 18,829 |  | 169,344 |
| mixed90 | 223,237 | 153,898 | 204,456 | 463,671 |
| mixed50 | 127,852 | 137,284 | 216,370 | 465,109 |

##### Operations per second, 4 threads (1M keys, 100-byte values, median of 3 runs)

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 170,710 | 248,215 | 167,359 | 2,582,665 |
| fillrandom | 110,658 | 201,775 | 184,732 | 1,496,184 |
| overwrite | 107,975 | 182,488 | 156,137 | 1,053,661 |
| readrandom | 818,542 | 217,142 | 124,125 | 1,369,771 |
| readmissing | 4,684,881 | 2,262,982 | 2,571,798 | 1,223,131 |
| readhot | 2,059,787 | 749,733 | 113,921 | 2,797,942 |
| scan100 | 88,937 | 34,535 |  | 307,954 |
| mixed90 | 522,384 | 192,202 | 97,289 | 1,284,980 |
| mixed50 | 166,923 | 153,124 | 101,186 | 1,186,414 |

##### Operations per second, 8 threads (1M keys, 100-byte values, median of 3 runs)

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 157,858 | 290,683 | 156,250 | 2,634,446 |
| fillrandom | 102,208 | 256,192 | 166,547 | 1,869,101 |
| overwrite | 95,906 | 245,126 | 155,972 | 1,837,106 |
| readrandom | 1,147,722 | 226,728 | 102,021 | 2,588,919 |
| readmissing | 4,350,690 | 3,733,924 | 10,480,335 | 2,198,193 |
| readhot | 3,015,572 | 993,118 | 104,852 | 5,038,982 |
| scan100 | 120,724 | 44,466 |  | 384,636 |
| mixed90 | 641,557 | 192,126 | 95,829 | 2,009,090 |
| mixed50 | 143,270 | 147,882 | 96,484 | 1,822,138 |

##### p50 latency in µs, 1 thread

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 2.4 | 3.8 | 2.8 | 0.5 |
| fillrandom | 2.8 | 4.6 | 2.9 | 1.6 |
| overwrite | 3.1 | 5.3 | 3.1 | 2.1 |
| readrandom | 1.8 | 2.9 | 3.4 | 1.7 |
| readmissing | 0.4 | 0.6 | 0.3 | 1.9 |
| readhot | 0.8 | 1.8 | 3.6 | 0.6 |
| scan100 | 20.4 | 50.6 |  | 5.2 |
| mixed90 | 3.3 | 4.8 | 3.7 | 1.8 |
| mixed50 | 4.3 | 5.5 | 3.6 | 1.9 |

##### p99 latency in µs, 1 thread

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 7.3 | 9.7 | 8.5 | 1.3 |
| fillrandom | 8.1 | 12.3 | 9.8 | 4.9 |
| overwrite | 8.9 | 19.2 | 8.7 | 5.9 |
| readrandom | 8.8 | 18.5 | 13.5 | 3.9 |
| readmissing | 1.9 | 2.5 | 0.8 | 5.7 |
| readhot | 6.2 | 10.5 | 15.8 | 3.2 |
| scan100 | 62.9 | 131.3 |  | 12.7 |
| mixed90 | 11.5 | 21.8 | 15.0 | 4.9 |
| mixed50 | 20.0 | 26.4 | 13.9 | 4.9 |

##### p99.9 latency in µs, 1 thread

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 55.0 | 73.4 | 48.4 | 3.2 |
| fillrandom | 62.0 | 100.5 | 75.3 | 15.2 |
| overwrite | 72.4 | 119.4 | 48.4 | 17.0 |
| readrandom | 34.3 | 76.7 | 47.9 | 14.3 |
| readmissing | 8.5 | 14.0 | 2.1 | 23.3 |
| readhot | 14.0 | 56.9 | 81.5 | 6.3 |
| scan100 | 172.4 | 267.8 |  | 93.4 |
| mixed90 | 60.2 | 115.5 | 47.9 | 16.3 |
| mixed50 | 92.5 | 135.8 | 58.3 | 15.7 |

##### Write amplification, 1 thread

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 2.91 | 1.86 | 1.13 | 0.00 |
| fillrandom | 6.03 | 5.67 | 1.13 | 0.00 |
| overwrite | 6.88 | 8.56 | 1.13 | 0.00 |
| mixed50 | 6.22 | 9.00 | 1.13 | 0.00 |

##### Write amplification without the log, 1 thread

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 1.78 | 0.86 | 1.13 | 0.00 |
| fillrandom | 4.90 | 4.67 | 1.13 | 0.00 |
| overwrite | 5.75 | 7.56 | 1.13 | 0.00 |
| mixed50 | 5.10 | 8.00 | 1.13 | 0.00 |

##### Disk bytes / live bytes, 1 thread

| workload | LSM-KV | RocksDB | Bitcask | In-memory map |
|---|---|---|---|---|
| fillseq | 0.94 | 1.00 | 1.13 | 0.00 |
| fillrandom | 1.04 | 1.10 | 1.13 | 0.00 |
| overwrite | 1.08 | 1.09 | 1.75 | 0.00 |
| mixed50 | 1.02 | 1.05 | 1.44 | 0.00 |

##### LSM-KV with universal compaction, 1 thread

| workload | disk_amp universal | ops_per_sec universal | write_amp universal |
|---|---|---|---|
| fillrandom | 1.04 | 218,247 | 4.58 |
| overwrite | 1.16 | 197,156 | 5.15 |

##### Overwrites per second by sync policy (1M keys, 100-byte values, median of 3 runs)

| store / sync | 1 | 4 | 8 |
|---|---|---|---|
| lsm / none | 241,842 | 136,867 | 158,473 |
| lsm / periodic | 259,202 | 133,294 | 161,229 |
| lsm / every | 1,394 | 5,822 | 11,172 |
| rocks / none | 204,271 | 155,170 | 225,499 |
| rocks / periodic | 201,767 | 229,985 | 291,763 |
| rocks / every | 1,714 | 6,114 | 10,771 |
| bitcask / none | 307,622 | 196,867 | 173,581 |
| bitcask / periodic | 322,582 | 173,681 | 191,245 |
| bitcask / every | 1,595 | 2,492 | 942 |

##### Writes per fsync with sync=every

| store | 1 | 4 | 8 |
|---|---|---|---|
| lsm | 1.0 | 2.5 | 4.5 |
| rocks | 1.0 | 2.5 | 4.3 |
| bitcask | 1.0 | 1.0 | 1.0 |

##### Bloom filter (1M keys, 100-byte values, median of 3 runs, 1 thread)

| store / workload | block_reads_per_op 0 | block_reads_per_op 10 | ops_per_sec 0 | ops_per_sec 10 |
|---|---|---|---|---|
| lsm / readmissing | 0.419 | 0.007 | 262,926 | 2,133,949 |
| lsm / readrandom | 0.391 | 0.388 | 283,107 | 232,262 |
| rocks / readmissing |  |  | 187,190 | 1,003,913 |
| rocks / readrandom |  |  | 199,918 | 198,217 |

## Against Redis through `redis-benchmark` (Phase 6.8)

The same load against real Redis and against the LSM-KV server, both speaking RESP, measured by Redis's own `redis-benchmark` with each persisting writes the same way. `scripts/bench-redis.sh` starts both servers in fresh directories, checks that each port is answered by the process it started, and runs:

```
redis-benchmark -p <port> -t set,get -n 1000000 -c 50 -P <pipeline> -r 1000000 -d 3 --csv
```

- **Where:** WSL2 on the machine above: Ubuntu 24.04, kernel 6.6.87.2, 10 vCPUs, 7.8 GiB RAM, ext4 on WSL's virtual disk. The client runs on the same machine and competes with the server for CPU.
- **Versions:** Redis 7.0.15 (Ubuntu package); LSM-KV at commit 0d96d52, `java -Xmx2g`, default options (4 MiB memtable, 64 MiB block cache).
- **Durability:**
  - Redis: `--appendonly yes --appendfsync <mode> --save ""`.
  - LSM-KV: `--fsync <mode>`.

  `everysec` fsyncs the log once a second. `always` fsyncs it before any reply that depends on it.
- **Load:**
  - `SET`: 1M requests over 1M random keys (`key:` plus 12 digits, 16 bytes) with 3-byte values, leaving ~632k distinct keys.
  - `GET`: 1M requests over the same key range, so ~37% are misses.
- **Repetitions:** three runs per configuration, medians shown. Redis was always measured first in each run.

| Configuration | Test | Redis req/s | LSM-KV req/s | LSM-KV / Redis | p50 ms, Redis / LSM-KV | p99 ms, Redis / LSM-KV |
|---|---|---|---|---|---|---|
| `everysec`, pipeline 16 | SET | 690,131 | 361,664 | 0.52 | 0.935 / 1.647 | 2.895 / 9.103 |
| | GET | 1,283,697 | 539,374 | 0.42 | 0.519 / 1.167 | 1.287 / 4.559 |
| `always`, pipeline 16 | SET | 214,179 | 161,603 | **0.75** | 3.519 / 4.423 | 7.367 / 13.031 |
| | GET | 1,338,688 | 609,384 | 0.46 | 0.503 / 1.079 | 1.207 / 3.447 |
| `everysec`, no pipelining | SET | 165,755 | 144,509 | 0.87 | 0.143 / 0.199 | 0.575 / 0.951 |
| | GET | 143,699 | 165,071 | 1.15 | 0.167 / 0.143 | 0.535 / 0.671 |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/redis-everysec-P16-dark.png">
  <img alt="Requests per second and median latency for SET and GET, Redis against LSM-KV, fsync everysec, pipeline 16" src="img/redis-everysec-P16.png">
</picture>

The other two configurations: [fsync always](img/redis-always-P16.png), [no pipelining](img/redis-everysec-P1.png). The raw CSVs, both servers' `INFO` output and logs are in `bench-results/redis-*` (git-ignored).

**Interpretation.**
- **With pipelining and `everysec`, Redis is about 2× faster on SET and 2.4× on GET.** This is the expected gap: a Redis GET is a hash-table lookup in memory, in C.
  - **An LSM-KV GET** parses into Java objects, then goes through the memtable's skip list. If it misses there, it goes through Bloom filters, the block cache and a table block.
  - **An LSM-KV SET** appends to the write-ahead log, then inserts into the skip list. Meanwhile the background thread flushed 20 memtables and ran 5 compactions in each run, competing for CPU.
  - **What LSM-KV buys with that:** the data doesn't have to fit in memory. Redis held all of it in RAM: 67 MB for these 632k keys.
- **With `fsync always` the gap narrows to 0.75× on SET**, because both servers are then limited by the disk, and both commit the same way:
  - Each event-loop round writes the log once and fsyncs once, before any reply leaves. Redis does this in `beforeSleep`; for LSM-KV see [DESIGN.md §7](DESIGN.md#7-the-server-resp-on-one-event-loop).
  - LSM-KV's `INFO` counted 2,359 fsyncs for 1,000,000 SETs, **about 424 writes per fsync**, across 50 clients with 16 commands each in flight.
- **Without pipelining the two are level** (0.87× SET, 1.15× GET, around 150k req/s each). Each request is then a network round trip, so most of the time goes to system calls and the WSL network path, not to either store. It isn't `redis-benchmark`'s single thread holding both back. A later check (one run each, 500k requests, in a session that was slower overall) gave it 4 threads with `--threads 4`, and both servers got slower, not faster: Redis SET 115k → 87k, LSM-KV SET 91k → 53k. So this configuration says little about either server.
- **Tail latency.**
  - With pipelining, LSM-KV's p99 is 1.8–3.5× Redis's. Its worst request in any run took 44 ms. Likely causes, not measured separately: garbage-collection pauses, and flushes and compactions competing for the CPU.
  - Redis's p99 was at most 8.0 ms in every run, but in 3 of its 18 tests a single request took 2.3–2.9 s. That happened in a SET and in a GET test, with `aof_delayed_fsync:0` and no warning in Redis's log, so it wasn't a slow AOF fsync. The cause wasn't found. `redis-benchmark` measures at the client, so the pause could be in the client or the VM. It moves those runs' throughput (one SET run at 226k instead of ~700k), which is why medians are shown.
