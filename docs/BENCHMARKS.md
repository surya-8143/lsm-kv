# Benchmarks

Every number here comes from a run on the machine below, with the exact command shown. Raw JMH output is kept in `bench-results/` (git-ignored).

## Machine and method

| | |
|---|---|
| CPU | Intel Core i5-1235U: 2 performance cores (4 threads) + 8 efficiency cores, 12 MB L3 |
| RAM | 16 GB |
| OS | Windows 11 Home, NTFS |
| JDK | Eclipse Temurin 25.0.5.1+2 LTS |
| Harness | JMH 1.37 |
| Power | On AC; Windows "Balanced" power plan |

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

**What it means for the store.** A real memtable is 4 MiB: about 30k entries of 100-byte values, which mostly fit in L2 and L3, so the gap measured at 1M keys (about 80 MB) overstates the in-store cost. Durable writes are also dominated by `fsync` (milliseconds), not microseconds of memtable work. The skip list is kept because it enables lock-free reads with a single writer (Phase 5), which a red-black tree does not. The before/after read-scaling benchmark in Phase 5 will measure that benefit.

**Methodology note.** The first run used no GC between iterations, 2 forks and no pinning. The skip list's `put` iterations drifted from 2.3 µs to 4.7 µs within a fork (garbage from earlier fills piling up), and forks disagreed by up to 40%. Adding `-gc true`, pinning and a third fork removed the drift and cut the `put` error from ±24% to ±10% for the skip list and from ±12% to ±5% for `ConcurrentSkipListMap`; `TreeMap`'s stayed below ±10% (±6% → ±9%). The ranking of the three structures was the same in both runs.

JMH 1.37 prints `sun.misc.Unsafe` deprecation warnings on JDK 25; they come from JMH itself and don't affect the results.
