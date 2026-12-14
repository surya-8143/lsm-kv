# Design

One chapter per component: the problem, the design, the alternatives considered, and the trade-offs. Chapters are added as components are built.

## 1. The memtable: a hand-written skip list

**Problem.** New writes need a sorted, in-memory structure: sorted so it can be flushed to disk in one sequential pass, and searchable so reads see the newest data.

**Design.** A skip list ([`SkipList`](../core/src/main/java/io/github/surya_8143/lsmkv/memtable/SkipList.java)):
- a sentinel head, nodes promoted one level with probability 1/4, at most 12 levels;
- heights from an injected, seedable random generator, so tests are deterministic;
- a delete stores a **tombstone** rather than removing the key, because older copies of the key will live in immutable files.

`MemTable.get` therefore has three outcomes: a value, a tombstone ("deleted, stop looking"), or `null` ("unknown here, ask an older layer").

**Alternatives.**
- **Red-black tree (`TreeMap`):** about 2× faster single-threaded at 1M keys in our benchmark. But rebalancing rotates pointers, which rules out the lock-free single-writer reads Phase 5 needs.
- **Hash map:** no order, so no scans and no sorted flush.

**Trade-off measured.** Each node keeps its forward pointers in a separate `Node[]` object, which costs one extra cache miss per hop. At 1M keys (about 80 MB, far beyond the 12 MB L3 cache) lookups are about 2.6× slower than `TreeMap`. A real memtable is 4 MiB and mostly cache-resident. See [BENCHMARKS.md](BENCHMARKS.md).

## 2. The write path: write-ahead log and group commit

**Problem.** An acknowledged write must survive a crash, but the memtable lives in memory.

**Design: the write-ahead rule.** Every write is appended to the log, and fsynced if the policy says so, *before* it is applied to the memtable and acknowledged. On open, the store replays every log in file-number order to rebuild the memtable.

```
write(batch) ─► WriteQueue ─► leader merges queued batches ─► log.append ─► fsync? ─► memtable.apply ─► wake writers
```

**Group commit** ([`WriteQueue`](../core/src/main/java/io/github/surya_8143/lsmkv/wal/WriteQueue.java), after LevelDB's `DBImpl::Write`):
- Writers join a FIFO queue, and the head becomes the leader.
- The leader merges the batches queued behind it (up to 1 MiB, or only 128 KiB more if its own batch is small) into one log record.
- Outside the lock, it writes that record with at most one fsync, then applies it to the memtable.

An fsync costs 0.5–2.3 ms on our laptop's NVMe drive (NTFS), so a single durable writer managed only 554–1,926 writes/s. Writers that arrive during one fsync share the next: 16 writers reached 8.5 writes per fsync and 5.6× the single-writer throughput ([BENCHMARKS.md](BENCHMARKS.md)). Only one leader runs at a time, so the log and the memtable always have a single writer.

**Sync policies** ([`SyncPolicy`](../core/src/main/java/io/github/surya_8143/lsmkv/wal/SyncPolicy.java)), mapping to Redis's `appendfsync always | everysec | no`:

| Policy | Process crash | Power loss |
|---|---|---|
| `EveryWrite` | nothing acknowledged lost | nothing acknowledged lost |
| `Periodic(1 s)` | nothing acknowledged lost | up to about 1 s of writes lost |
| `None` | nothing acknowledged lost | whatever the OS hadn't written back |

A process crash never loses acknowledged writes under any policy, because they are already in the OS page cache, which outlives the process. Only an OS crash or power loss discards it.

**Recovery details.**
- **Torn tails:** the reader distinguishes a torn tail (nothing valid follows the bad record) from corruption (a valid record follows). A torn tail is truncated, but only in the newest log, before the new log is created. Otherwise a power loss could leave the torn tail in a log that is no longer the newest.
- **Directory fsync:** after creating a log, the store fsyncs the directory. On Linux, fsyncing a file does not persist its directory entry, so without this a power loss can delete a fully synced log. Removing that call makes every power-loss test fail. On Windows (NTFS) the directory sync is a no-op.
- **Sticky failures:** if an append or fsync fails, the log's contents are unknown (cf. PostgreSQL's "fsyncgate"). Every later write fails fast; reads keep working.

**Alternatives.**
- **Fsync per write without grouping:** simple, but throughput is bounded by fsync latency.
- **LevelDB's 32 KiB block-structured log:** it can resynchronize after corruption without a byte-by-byte scan, but it is more complex. Our logs are bounded by the memtable size, so a full scan after a rare bad record is cheap.
- **Appending log deltas to the MANIFEST:** relevant in Phase 3; see that chapter when it exists.

**Known limitation.** If a value itself contains a byte sequence that forms a valid frame (for example, an application storing log records as values), a torn write of that record can look like corruption in paranoid mode.

## 3. SSTables, flush, the MANIFEST and recovery

**Problem.** Memory is finite and log replay gets slower as the log grows. Data has to move into a durable, sorted, searchable form, and the store needs to know, after any crash, exactly which files are live.

**Design: immutable sorted tables.** When the memtable passes `memtableSize` (4 MiB), the commit leader:
1. Starts a new log and fsyncs the directory.
2. Freezes the memtable as the *immutable memtable* (still readable) and starts an empty one.
3. Writes the immutable memtable, in key order, to a new **level-0 table**, tombstones included, and fsyncs it.
4. Writes a MANIFEST that lists the table and records the new log number.
5. Drops the immutable memtable and deletes logs below the new log number.

The order makes every crash point safe, and each one is tested by halting a child JVM there:

| Crash after | On disk | Recovery |
|---|---|---|
| Step 3 (`flush.after-table-write`) | An unlisted table, plus the old log | Deletes the orphan table, replays the log |
| Step 4 (`flush.after-manifest`) | The new MANIFEST, plus an obsolete log | Ignores the log below the log number, then deletes it |
| Writing `MANIFEST.tmp` (`manifest.after-tmp-write`) | The old MANIFEST, plus a temp file | Deletes the temp file; the old state is still consistent |

**Table format** (details in [FORMATS.md](FORMATS.md)):
- **Data blocks:** about 4 KiB each, prefix-compressed, with a full key every 16 entries.
- **Sparse index:** one entry per block (last key, offset, size), searched with binary search.
- **Footer:** 48 bytes, with a magic number.

A point lookup reads exactly one block. Every byte is covered by a checksum or the magic number.

**Why immutable?**
- No in-place updates, so there are no torn pages to repair, readers never need locks, and caching (Phase 4) is trivial.
- Writes are always sequential.
- The cost: obsolete versions and tombstones pile up until compaction (Phase 5) merges tables.

**Read path.** Memtable → immutable memtable → level-0 tables newest first. Each table's key range is checked first, so tables that can't contain the key are skipped; the first answer wins, and a tombstone means "not found". Scans merge all sources with a k-way [`MergingIterator`](../core/src/main/java/io/github/surya_8143/lsmkv/iterator/MergingIterator.java) (a min-heap on key, then source age).

**The MANIFEST** is one checksummed record holding the whole state. It is replaced atomically: write `MANIFEST.tmp`, fsync, rename over `MANIFEST`, fsync the directory. A [`VersionSet`](../core/src/main/java/io/github/surya_8143/lsmkv/version/VersionSet.java) installs a new immutable [`Version`](../core/src/main/java/io/github/surya_8143/lsmkv/version/Version.java) only after its MANIFEST is durable.

**Recovery** ([`LsmStore.open`](../core/src/main/java/io/github/surya_8143/lsmkv/LsmStore.java)):
1. Lock the directory, load the MANIFEST, and raise the file counter past every number on disk.
2. Open and verify every listed table.
3. Replay logs at or above the log number, flushing to level 0 whenever the memtable fills.
4. Flush the rest and write a MANIFEST that points at a fresh log.
5. Start that log, and delete obsolete logs and orphan tables.

Recovery is idempotent, and a crash *during* recovery is itself recoverable (tested). A clean `close()` flushes, so the next open replays nothing.

**Alternatives.**
- **LevelDB's append-only MANIFEST log:** cheaper per edit for stores with thousands of tables. Our snapshot rewrite is simpler and is a few KB here.
- **B-tree pages updated in place:** cheaper reads and no compaction, but random writes, write-ahead pages for torn-page protection, and locking for readers.

**Known Phase 3 limitations** (Bloom filters arrive in Phase 4, compaction and background flushing in Phase 5):
- Without compaction, level 0 grows without bound, and a point lookup may read one block from every table whose range covers the key.
- Without Bloom filters, even lookups for absent keys read blocks.
- Flushes run on the writing thread.

## 4. Faster reads: Bloom filters, the block cache and the loser tree

### Bloom filters

**Problem.** Level 0's tables overlap, so a lookup may check many tables, and a key that isn't in a table still costs a block read from it. Lookups for absent keys are common: "does this user exist?", inserts that check first, and every miss in a read-through cache.

**Design.** Every table carries a Bloom filter over all its keys ([`BloomFilterBuilder`](../core/src/main/java/io/github/surya_8143/lsmkv/bloom/BloomFilterBuilder.java)):
- 10 bits per key by default;
- k = round(10·ln 2) = 7 bit positions per key, computed as (h1 + i·h2) mod m from one 128-bit [Murmur3](../core/src/main/java/io/github/surya_8143/lsmkv/util/Murmur3.java) hash (Kirsch–Mitzenmacher double hashing).

A lookup asks the filter before the index. "No" is certain, and the table is skipped without reading a block. "Maybe" is wrong about 0.82% of the time in theory; we measured 0.86% over 100k absent keys (9.06% at 5 bits/key against 9.2% in theory). **Tombstones go into the filter too:** otherwise a read would skip the table holding the tombstone and find the older value it was meant to hide (tested).

**Alternatives.**
- **Cuckoo or xor filters:** a smaller false-positive rate per bit, but more complex to build.
- **Partitioned filters (RocksDB):** load one filter piece per index block, which matters only when filters stop fitting in memory.

### Block cache

**Problem.** Hot keys are read again and again; each read is a positional read plus a CRC check plus block parsing.

**Design.**
- **Structure:** a hand-written LRU ([`LruCache`](../core/src/main/java/io/github/surya_8143/lsmkv/cache/LruCache.java)): a `HashMap` to find nodes, plus a doubly linked list between sentinel nodes in recency order. Get, put and evict are all O(1).
- **Capacity:** measured in bytes (block size + 96).
- **What's cached:** *parsed, checksum-verified* blocks, keyed by (file number, offset). File numbers are never reused, so a stale entry can never be served for another table.
- **Sharding:** [`ShardedLruCache`](../core/src/main/java/io/github/surya_8143/lsmkv/cache/ShardedLruCache.java) uses up to 16 shards by key hash, so readers rarely contend for one lock. Each shard gets at least 64 KiB: with 16 shards, a 2 KiB cache gave each shard less than one block and cached nothing, which a test caught.

**Alternatives.**
- **CLOCK, or LRU with a second-chance queue (RocksDB's mid-point insertion):** better resistance to scans flushing out hot blocks.
- **Relying on the OS page cache alone:** blocks would still need a CRC check and parsing on every read.

### Merging: loser tree vs heap

A scan merges up to dozens of sources. A binary heap costs about 2·log₂k comparisons per output, because sift-down compares against both children at each level. A [loser tree](../core/src/main/java/io/github/surya_8143/lsmkv/iterator/LoserTree.java) stores each match's loser, so replaying the winner's path costs exactly one comparison per level. Measured: log₂k comparisons per advance (3/4/6 at k = 8/16/64) against 5.7/7.7/11.3 for the heap, and 1.5–2× faster for 5 of 6 tested k. The loser tree is the default; the heap remains as a strategy option.

## 5. Compaction

**Problem.** Every flush adds a level-0 table, and level-0 tables overlap. Left alone, a lookup checks every one of them, deleted and overwritten data is never reclaimed, and a scan merges hundreds of sources. Compaction merges tables to bound all three. Any compaction policy trades three costs against each other (the **RUM conjecture**: read, update, memory/space):
- read amplification: tables checked per lookup;
- write amplification: bytes written to disk per byte the user wrote;
- space amplification: bytes on disk per live byte.

### Leveled compaction (the default)

**Shape.** Level 0 holds whole flushed tables, newest first, which may overlap. Each level n ≥ 1 is **one sorted run**: tables sorted by key, never overlapping, with a byte budget of `level1MaxBytes` (10 MiB) × `levelMultiplier`ⁿ⁻¹ (10×). A lookup checks every L0 table and then at most one table per deeper level, found by binary search on `largest` ([LevelIterator.java:63](../core/src/main/java/io/github/surya_8143/lsmkv/iterator/LevelIterator.java#L63)).

**Which level** ([CompactionPicker.java:59](../core/src/main/java/io/github/surya_8143/lsmkv/compaction/CompactionPicker.java#L59)). Each level gets a score: L0 = files / `l0CompactionTrigger` (4), since every L0 file costs every lookup. Level n = bytes / budget. The highest score ≥ 1 wins.

**Which files.**
- From L0: all of its files, so whatever stays in L0 is always newer than L1.
- From level n: one file, the first after that level's **compact pointer** (the largest key of its previous compaction, kept in the MANIFEST), wrapping around. Successive compactions therefore sweep the key space round robin instead of rewriting the same hot range ([CompactionPicker.java:156](../core/src/main/java/io/github/surya_8143/lsmkv/compaction/CompactionPicker.java#L156)).
- Either way, plus every next-level file that overlaps the inputs' key range.

**The job** ([CompactionJob.java:82](../core/src/main/java/io/github/surya_8143/lsmkv/compaction/CompactionJob.java#L82)):
```
trivial move?  (one input, nothing overlapping below, not manual)
   └─ yes: MANIFEST edit "delete from n, add to n+1"; no bytes rewritten
merge(L0 newest→oldest | the input) + LevelIterator(next-level inputs)   // newest version of each key wins
   drop a tombstone if no level below the output could hold its key  (isBaseLevelForKey)
   cut an output table at targetFileSize
crash point compaction.after-outputs
logAndApply(delete inputs, add outputs, compact pointer)                 // the commit point
crash point compaction.after-manifest
inputs marked obsolete: deleted when the last reader releases them
```

**When can a tombstone be dropped?** Only when nothing older could resurrect the key. That holds when no table in any level below the output overlaps it ([Compaction.java:96](../core/src/main/java/io/github/surya_8143/lsmkv/compaction/Compaction.java#L96)). Drop it any earlier and an older value in a deeper level would reappear. `CompactionTest` and `TombstoneGcTest` check that both the value and its tombstone eventually disappear.

**Flow control.** Writers slow down once L0 reaches `l0SlowdownTrigger` (8 files): each write sleeps 1 ms once, which spreads the delay over many writes. At `l0StopTrigger` (12 files) they wait for compaction (`makeRoomForWrite`, [LsmStore.java:719](../core/src/main/java/io/github/surya_8143/lsmkv/LsmStore.java#L719)). Without a stop, a writer faster than compaction would grow L0, and with it read amplification, without bound.

### Universal compaction (`compactionStyle = UNIVERSAL`)

Every table stays on level 0 as a **sorted run**, newest first. Once there are at least `l0CompactionTrigger` runs, the picker grows a window from the newest run, adding the next older run while its size is ≤ 1.2 × the window so far, and merges the window if it has at least two runs ([CompactionPicker.java:129](../core/src/main/java/io/github/surya_8143/lsmkv/compaction/CompactionPicker.java#L129)). The output is one unsplit table that takes the window's place. Since the window always starts at the newest run, file-number order stays age order. Tombstones are dropped only if the window includes the oldest run. If no window qualifies and the runs reach the slowdown trigger, the newest runs are merged anyway. Without this fallback, runs that grow too fast would pile up to the stop trigger with nothing eligible, and writers would wait forever.

**Measured** (1M keys, then 2M random overwrites; [BENCHMARKS.md](BENCHMARKS.md#leveled-vs-universal-compaction-phase-56)):

| | Write amp | Space amp (mean / max) | Tables probed per lookup | Blocks read per lookup |
|---|---|---|---|---|
| Leveled | 7.22 | 1.11 / 1.13 | 1.61 | 1.01 |
| Universal | 3.74 | 1.35 / 1.88 | 3.66 | 1.02 |

Universal halves write amplification because it merges runs of similar size. Leveled instead merges a small input into a level ten times larger. The price is space: overwritten versions live until their runs meet, and a big merge temporarily needs room for its inputs and its output. Lookups also probe more tables. Bloom filters reject almost all of those probes, so the extra cost is CPU, not I/O. Scans pay it fully.

**Alternatives.**
- **Pure size-tiered (Cassandra STCS):** like universal, with buckets of similar-size tables; the same trade-offs.
- **Dynamic level sizes (RocksDB `level_compaction_dynamic_level_bytes`):** size levels from the last one up, so the last level always holds ~90% of the data. Our fixed budgets explain the small run's 1.52 space amplification: with 23 MB of data, the last level is only about twice L1.
- **Subcompactions and parallel compaction threads:** split a big compaction by key range across threads. One background thread is enough at this scale.

## 6. Background work, lifetimes and concurrency

**Problem.** Flushes and compactions take seconds and must not block writers or readers. Readers may still be using tables that a compaction just replaced. On Windows, a file that is open can't be deleted.

**One background thread** (`lsmkv-bg`, [LsmStore.java:850](../core/src/main/java/io/github/surya_8143/lsmkv/LsmStore.java#L850)) waits on `bgWork`. Its priorities:
1. Flush the immutable memtable first, since writers may be waiting for it.
2. Then run a requested manual compaction.
3. Then the compaction the picker chooses.

After each step it signals `bgDone` and looks again. The memtable is rotated by the write leader: sync and close the log, start a new one, freeze `mem` as `imm`, start a fresh memtable. So writes continue while `imm` is flushed. The cost, as in LevelDB: a long compaction delays the next flush.

**Lifetimes: reference counting.**
- [`TableHandle`](../core/src/main/java/io/github/surya_8143/lsmkv/version/TableHandle.java) is one open table. Each version that lists it holds a reference, and the handle closes when the last one goes. It **deletes its file only if** a MANIFEST edit removed it (`markObsolete`). At shutdown every count reaches zero but nothing is obsolete, so nothing is deleted.
- [`SuperVersion`](../core/src/main/java/io/github/surya_8143/lsmkv/version/SuperVersion.java) bundles the memtable, the immutable memtable and the table version.
- A read pins the current super version by taking a reference under a tiny lock (`svLock`), then works with no lock at all. Without that lock, a reader could load the pointer just as the store releases the last reference to that super version.
- Scans pin it until they are closed. A compaction can therefore replace tables mid-scan: the old files stay readable and are deleted afterwards (`PinnedFilesTest`). A test extension fails any test that leaves an iterator open.

**Lock-free memtable reads** ([SkipList.java:35](../core/src/main/java/io/github/surya_8143/lsmkv/memtable/SkipList.java#L35)). The write queue guarantees a single writer, so the skip list needs no lock for readers:
- A new node's forward pointers are filled with plain writes ([SkipList.java:155](../core/src/main/java/io/github/surya_8143/lsmkv/memtable/SkipList.java#L155)), then the node is linked bottom-up with volatile writes ([SkipList.java:159](../core/src/main/java/io/github/surya_8143/lsmkv/memtable/SkipList.java#L159)).
- A volatile write *happens-before* any read that sees it, so a reader that finds the node sees it fully built.
- Bottom-up linking keeps level 0, the complete list, correct at every instant. Upper levels are only shortcuts, and a reader that misses one just walks further.
- An overwrite is one volatile write of an immutable `Value`, so a reader sees the old value or the new one, never a mix.

Measured with 1 writer and 1/4/8 readers, total reader throughput went from 0.013/0.20/1.09 to 0.61/2.58/4.90 M ops/s, and the writer no longer starves ([BENCHMARKS.md](BENCHMARKS.md#memtable-read-scaling-phase-54)). Scans read the live memtable, so they are *weakly consistent*: a write made during a scan may or may not appear, but a scan never sees a torn value and never goes backwards.

**Lock order:** write queue → log lock (only to record a failure) → `mutex` → `svLock`. Readers take only `svLock`, briefly. The background thread takes `mutex` only to hand work over, never while doing I/O.

**Errors.** The first failure to write the log, a table or the MANIFEST, in the foreground or the background, is kept as `bgError`. From then on:
- writes fail fast;
- reads keep working from what is already installed;
- `close()` still succeeds;
- the next open recovers from the last durable state (`BackgroundErrorTest`).

There is no retry: after a failed write it's unknown what reached the disk, and only recovery knows how to read the disk back.

**Crash safety of a layout change.** `logAndApply` is the commit point:
1. Write `MANIFEST.tmp` and fsync it.
2. Fsync the directory, so every new table it names is durable.
3. Rename it over `MANIFEST`.
4. Fsync the directory again.

Only then are the replaced tables marked obsolete. A crash before the rename leaves the old layout; recovery deletes the new tables as orphans. A crash after it leaves the new layout; recovery deletes the old tables. Step 2 was added in Phase 5: a simulated power cut right after a compaction's rename left a MANIFEST naming tables whose directory entries were never made durable (`PowerLossCompactionTest`). `testkit/InvariantChecker` re-reads every MANIFEST the tests commit and checks that its layout is valid and that every table it lists exists on disk.

**Alternatives.**
- **A thread pool for compactions (RocksDB `max_background_jobs`):** more throughput on many cores, at the price of picking non-conflicting compactions concurrently.
- **Hazard pointers or epochs** instead of reference counts: cheaper for very hot reads, but much harder to get right in Java, where the GC already handles memory safety and only file lifetimes need counting.
- **A lock-free multi-writer skip list (`ConcurrentSkipListMap`):** not needed, because group commit already gives one writer. A single writer also makes the reasoning far simpler: no CAS loops, no helping, no deletion races.

## 7. The server: RESP on one event loop

**Problem.** Existing Redis clients (redis-cli, redis-benchmark, Jedis) should work against the store unchanged. That has to hold without one thread per connection. `fsync=always` must stay fast, and a slow or hostile client must not be able to use up the server's memory.

**Protocol** ([`RespParser`](../core/src/main/java/io/github/surya_8143/lsmkv/server/RespParser.java), [`RespWriter`](../core/src/main/java/io/github/surya_8143/lsmkv/server/RespWriter.java)):
- RESP2 arrays of bulk strings come in, plus the inline commands that telnet sends.
- **The parser is incremental.** It keeps its state between reads, so a command split across any number of TCP segments parses the same as one sent whole. `RespParserFuzzTest` checks this by cutting random command streams at random points.
- **Memory follows the bytes received, not the sizes a header declares.** A header of `*1000000` makes the parser allocate 1,024 argument slots, and `$4000000` makes it allocate 64 KiB; both grow only as bytes arrive. Without this cap, a few dozen bytes of headers could make the server allocate gigabytes.
- **Limits:**
  - at most 1,048,576 arguments per command, as in Redis;
  - an inline line may be at most 64 KiB;
  - a bulk string may be at most the store's largest key or value plus 1 KiB (4 MiB values by default).
- **Anything malformed or over a limit** gets `-ERR Protocol error: ...` after the replies to the commands before it, and the connection then closes, as Redis does.

Commands ([`CommandHandler`](../core/src/main/java/io/github/surya_8143/lsmkv/server/CommandHandler.java)):
- `GET`, `SET` (with `NX`/`XX`; the TTL options are refused), `DEL`, `EXISTS`, `MGET`, `MSET`;
- `RANGE start end [LIMIT n]`, an extension that exposes the store's ordered scans;
- `PING`, `ECHO`, `INFO`, `QUIT`;
- just enough of `COMMAND`, `CONFIG GET` and `CLIENT` for redis-benchmark and Jedis to start.

A store error or an unexpected exception becomes an error reply and leaves the connection open, so one bad request can't take the server down. Every store call happens before the first byte of its reply is written, so a failure never leaves half a reply behind.

**One thread, in rounds** ([EventLoopServer.java:185](../core/src/main/java/io/github/surya_8143/lsmkv/server/EventLoopServer.java#L185)):

```
select ─► read once from each readable connection, parse, run its commands ─► one fsync if the round wrote (always) ─► write to every connection with replies
```

- **One thread owns everything:** the selector, every connection and every store call. Commands from different clients never interleave, so `SET NX` is atomic without a lock, as in Redis.
- **The store's own background thread** still does flushes and compactions. The event loop only runs memtable operations and table reads.
- **Replies are written at the end of the round**, as Redis does in `beforeSleep`. Usually the kernel takes a whole reply in one `write`; `OP_WRITE` is registered only when something is left over.

**Group commit across clients** ([EventLoopServer.java:286](../core/src/main/java/io/github/surya_8143/lsmkv/server/EventLoopServer.java#L286)):
- In `always` mode the store is opened with `SyncPolicy.None`.
- The loop calls `syncWal()` once in each round that wrote, before it sends any of that round's replies. Every write in the round, from any client and any pipeline, shares that fsync. It is the same idea as the `WriteQueue` in chapter 2, but it groups writes across connections instead of threads.
- **A client never sees a write that isn't durable.** A read of a fresh value in the same round waits for the same fsync, because its reply is sent after it.
- **If the fsync fails, the server stops** and sends none of that round's replies, so nothing that may not be on disk is acknowledged.

In one `PipelineIT` run, 13,334 pipelined writes were acknowledged after 78 fsyncs. `everysec` maps to `Periodic(1 s)` and `no` to `None`. `ServerRestartIT` kills a server running in a child JVM and checks that every acknowledged write is still there after a restart.

**Backpressure** ([Connection.java:91](../core/src/main/java/io/github/surya_8143/lsmkv/server/Connection.java#L91)). A client can pipeline commands and never read the replies. Three limits keep that bounded:
- **Soft limit (32 MiB of unsent output).** The connection stops running its queued commands and stops reading from its socket. TCP flow control then pushes back: the client's send buffer fills up and its writes block. Once the output drains below the limit, the queued commands run in a later round.
- **Hard limit (256 MiB).** The connection is closed. Commands stop at the soft limit, so only a single huge reply can get past it.
- **Reply limit.** `MGET` and `RANGE` replies may carry at most the hard limit:
  - `RANGE` truncates, but always returns at least one pair, so a caller can page through;
  - `MGET` is refused with an error.

  Without this limit, `RANGE - + LIMIT 100000` over 1 MiB values would try to build a 100 GB reply.

So a client that never reads costs at most the soft limit, plus one reply, plus a 65 KiB read buffer. In `BackpressureIT` the server ran 2 of 200 large `GET`s before the client read anything, while a second client was still served.

Redis does this differently. It keeps running a pipelining client's commands and buffers the replies, capped by `client-output-buffer-limit` (unlimited for normal clients by default) and, since 7.0, by `maxmemory-clients`. We stop reading instead: the client is slowed down, not dropped.

**Alternatives.**
- **A thread per connection** (blocking sockets or virtual threads):
  - Simpler code, and reads could run in parallel, since the store is thread-safe and memtable reads take no lock.
  - But commands would interleave, so `SET NX`/`XX` would need a lock.
  - In `always` mode, grouping would come from the `WriteQueue`'s leader instead of the round.
  - It is a reasonable design. The event loop keeps Redis's semantics: each command is atomic and replies keep their order.
- **Netty:** a runtime dependency, which this project rules out.
- **Several event loops**, or I/O threads as in Redis 6: they would spread parsing and socket writes across cores, at the cost of handing commands between threads. Left out so that one thread owns all server state.
- **Writing each reply as soon as it is ready:** one syscall per command instead of per round. In `always` mode it would also give up the shared fsync.

**Trade-offs.**
- Every command runs on one core.
- A `GET` that misses the block cache stalls every client for the length of one disk read. Redis never pays this because it keeps all data in memory, but its dataset must fit in RAM; ours doesn't have to.

## 8. Raft: a deterministic core, tested by simulation

**Problem.** `v1.1` replicates the store across three nodes so that it survives losing any one of them. That takes consensus: every node must apply the same commands in the same order while nodes crash and restart, messages are lost, delayed, duplicated or reordered, and the network splits. Consensus bugs hide in rare interleavings, so the code must also be testable in a way that finds those interleavings and can replay them.

**Shape: a pure state machine** ([`RaftCore`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java)), as in etcd/raft:
- **Nothing inside does I/O or keeps time.** There are no threads, clocks, sockets or files. Time arrives as `tick()` and the network as `step(message)`. Clients call `propose(command)` and `readIndex(ctx)`. The randomness for election timeouts comes from a generator passed in.
- **Everything the node wants done comes out of `ready()` as one `Ready`:**
  - the hard state and log entries to persist, and where to truncate first;
  - the messages to send;
  - the committed entries to apply;
  - the reads that a majority has confirmed.
- **The caller handles a Ready in a fixed order:**
  1. persist;
  2. send;
  3. apply;
  4. call `advance(ready)`.

  Nothing else may be called between `ready()` and `advance()`; the core throws if it is.
- **Persisting before sending is what makes crashes safe.** A vote or an acknowledgement is a promise about the node's disk, such as "I voted for node 3 in term 7" or "I hold entry 42". If the message left first and the node then crashed, it could restart without that state and break the promise.
- **One core, two drivers.** The same code runs in the simulator and in the server. The server adds a thread, a timer, a file-backed log and TCP ([chapter 9](#9-replication-the-raft-runtime-and-cluster-mode)).

**Roles.** A node starts as a follower, in the term and with the vote and log its storage holds:

```mermaid
stateDiagram-v2
    [*] --> Follower: start or restart
    Follower --> PreCandidate: election timeout
    PreCandidate --> Candidate: a majority would vote for it
    PreCandidate --> PreCandidate: election timeout
    Candidate --> Leader: a majority votes for it
    Candidate --> PreCandidate: election timeout
    PreCandidate --> Follower: a majority refuses, or a leader is heard
    Candidate --> Follower: a majority refuses, or a leader of its term is heard
    Leader --> Follower: no majority heard within an election timeout (check-quorum)
    note right of Follower
        Any role becomes a follower on seeing a higher term,
        except for pre-vote traffic and vote requests during the lease.
    end note
```

With pre-vote turned off, an election timeout leads straight to Candidate.
- **Pre-candidate:** keeps its term and asks the other nodes whether they would vote for it in term + 1.
- **Candidate:** increments its term and votes for itself.
- **Election timeouts** are drawn from [10, 20) ticks. A leader sends heartbeats every 2 ticks.

**Figure 2, rule by rule.** Figure 2 of the [Raft paper](https://raft.github.io/raft.pdf) summarizes the whole algorithm. This is where each part lives:

| Figure 2 | Here |
|---|---|
| **State:** persistent `currentTerm`, `votedFor`, `log[]` | `HardState(term, votedFor, commit)` and the log's unpersisted entries. The caller writes them from each `Ready` before sending its messages ([RaftCore.java:344](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L344)). `commit` rides along, but the runtime saves it only with a term or vote change; see below. |
| Volatile `commitIndex`, `lastApplied` | `commit` and `applied`. `applied` moves when the caller calls `advance` after applying a Ready's entries ([RaftCore.java:362](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L362)). |
| Leaders: `nextIndex[]`, `matchIndex[]` | `Progress.next` and `Progress.match`, plus the replication mode and the window of messages in flight ([RaftCore.java:130](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L130)) |
| **AppendEntries** arguments | `AppendEntries(term, from, to, prevIndex, prevTerm, entries, commit, readCtx)`. `readCtx` is for ReadIndex. |
| AppendEntries results: `term`, `success` | `AppendEntriesResp(term, from, to, success, matchIndex, rejectedIndex, conflictIndex, conflictTerm, readCtx)`. The reply names the index that matched or was rejected, so the leader doesn't have to remember what it sent. |
| Receiver 1: reply false if `term < currentTerm` | [RaftCore.java:257](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L257), for every kind of message. Stale requests are answered with the current term; stale replies are dropped. |
| Receiver 2: reply false if there is no entry at `prevLogIndex` with term `prevLogTerm` | [RaftCore.java:599](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L599), with the conflict hints |
| Receiver 3: if an existing entry conflicts with a new one, delete it and all that follow | [RaftCore.java:618](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L618). This happens only on a real conflict, so a delayed, shorter AppendEntries never truncates. Truncating a committed entry throws. |
| Receiver 4: append any new entries | [RaftCore.java:628](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L628) |
| Receiver 5: `commitIndex = min(leaderCommit, index of last new entry)` | [RaftCore.java:632](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L632). The "last new entry" is the last index this message verified, not the end of the log. Beyond it, the log may still hold an old leader's entries. |
| **RequestVote** arguments and results | `RequestVote(term, from, to, lastIndex, lastTerm, preVote)` and `RequestVoteResp(term, from, to, granted, preVote)` |
| Receiver 1: reply false if `term < currentTerm` | as for AppendEntries |
| Receiver 2: grant if `votedFor` is null or the candidate, and the candidate's log is at least as up to date | [RaftCore.java:530](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L530). "Up to date" (§5.4.1, the election restriction) means a higher last term, or the same last term and a log at least as long ([RaftLog.java:165](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftLog.java#L165)). As in etcd, a node also refuses while it knows a leader of the term. |
| **All servers:** if `commitIndex > lastApplied`, apply | the Ready's `committedEntries` ([RaftCore.java:353](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L353)) |
| All servers: a term `T > currentTerm` means set `currentTerm = T` and become a follower | [RaftCore.java:244](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L244). The exceptions are pre-vote traffic and vote requests during the lease. |
| **Followers:** answer RPCs; on an election timeout without hearing from the leader or granting a vote, become a candidate | `tick()` ([RaftCore.java:220](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L220)). The timer resets on AppendEntries ([RaftCore.java:597](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L597)) and on granting a vote. |
| **Candidates:** increment the term, vote for self, reset the timer, send RequestVote | `campaign` ([RaftCore.java:510](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L510)) |
| Candidates: a majority makes a leader; AppendEntries from a new leader makes a follower; a timeout starts a new election | `tallyAndAct` ([RaftCore.java:561](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L561)), [RaftCore.java:593](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L593), and `tick()` |
| **Leaders:** on election, send heartbeats, and repeat them when idle | `becomeLeader` sends every follower its no-op ([RaftCore.java:457](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L457)). Heartbeats go out every `heartbeatTicks` ([RaftCore.java:660](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L660)). |
| Leaders: on a client command, append it and respond after it is applied | `propose` ([RaftCore.java:281](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L281)). The runtime answers once an entry is applied at that index with the term it was proposed in. |
| Leaders: if `lastIndex ≥ nextIndex`, send entries from `nextIndex`. On success, update `nextIndex` and `matchIndex`; on an inconsistency, decrement `nextIndex` and retry. | `replicate` and `sendAppend` ([RaftCore.java:695](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L695)), and the reply handling at [RaftCore.java:739](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L739). The leader jumps using the conflict hints instead of decrementing. |
| Leaders: if some `N > commitIndex` has a majority with `matchIndex ≥ N` and `log[N].term == currentTerm`, set `commitIndex = N` | `maybeCommit` ([RaftCore.java:796](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftCore.java#L796)). The term check is the Figure 8 rule. |

**Why the commit rule checks the term (Figure 8).** Suppose a leader of term 4 learns that a majority holds entry 2 from term 2. It still may not commit that entry by counting. A node whose log ends in term 3 can still win term 5, because its last term beats 2. It would then overwrite entry 2 on that majority. Once an entry from the leader's own term commits, though, the election restriction stops anyone without it from winning, and everything before it is safe too. `RaftScenarioTest` builds this situation message by message and checks that entry 2 is not committed and is later overwritten.

**Beyond Figure 2.** A working cluster needs more than Figure 2 lists. The paper and Ongaro's thesis describe most of it, and etcd adds the rest:
- **A no-op on election (§8).** By the commit rule, a new leader can't commit earlier terms' entries by counting. So it appends an empty entry of its own term at once; when that commits, so does everything before it. The no-op also tells the leader its commit index, which ReadIndex needs. Without it, a leader elected after a crash may never commit entries already on a majority until some client writes.
- **Pre-vote (thesis §9.6).** Before a real election, a node asks "would you vote for me in term T + 1?" and nobody changes term. A node cut off by a partition keeps timing out. Without pre-vote its term keeps climbing, and when it returns, that higher term deposes the working leader. With pre-vote it can't win the pre-vote, so its term stays where it was.
- **Check-quorum and the lease.**
  - A leader that hasn't heard from a majority within an election timeout steps down. A leader stuck in a minority therefore stops taking writes that could never commit.
  - In turn, a node that heard from its leader within the minimum election timeout ignores vote requests for a higher term. The sender is probably back from a partition.
  - Neither rule affects safety, only when elections happen. With pre-vote, they keep a flapping node from disrupting a healthy cluster.
- **Flow control per follower (etcd's `Progress`).** Each follower is in one of two modes:
  - *Probe*: one AppendEntries in flight at a time, while the leader looks for the point where their logs agree.
  - *Replicate*: after a success, the leader streams new entries without waiting, up to 64 unacknowledged messages of up to `maxMessageBytes` each.

  A rejection puts a follower back in probe mode. Suppose a follower's match index hasn't moved since the previous heartbeat while entries are outstanding. Then its next heartbeat resends one message from the match point. A lost message is repaired within a heartbeat, and a slow link isn't flooded with copies of the whole window.
- **Conflict hints (end of §5.3).** A follower that rejects an append says why:
  - its log is too short: `conflictIndex = lastIndex + 1`;
  - or it has term T at `prevIndex`: `conflictTerm = T`, and `conflictIndex` is the first index of term T in its log.

  The leader then jumps over the whole conflicting term instead of stepping back one entry per round trip. `RaftScenarioTest` repairs a follower with 40 divergent entries after a single rejection.
- **Stale rejections are ignored.** Each rejection names the `prevIndex` it rejected, in `rejectedIndex`, a field Figure 2 doesn't have. With delays and duplicates, an old rejection can arrive after the leader has already found the match point. Acting on it would throw the follower back into probe mode for nothing. So the leader acts on a rejection only if it is:
  - in probe mode, for the one probe it is waiting for;
  - in replicate mode, for an index above the match point.

  etcd's `MaybeDecrTo` does the same. The simulator found this: without the check, followers flipped between modes and some runs never settled.
- **Linearizable reads without writing to the log (ReadIndex, thesis §6.4):**
  1. `readIndex(ctx)` records the commit index and sends heartbeats carrying `ctx`.
  2. Once a majority answers, the node was still the leader when the read was asked. So every write acknowledged before then is at or below that index.
  3. The runtime serves the read after applying that far.

  A new leader first waits for its no-op to commit, because until then it doesn't know its commit index. One confirmation covers every read registered before it, so reads are batched. A deposed leader never gets its majority, so it never answers.
- **The commit index travels in the hard state**, as in etcd, but Figure 2 lists it as volatile, and the runtime treats it that way: it rewrites the hard state only when the term or vote changes ([chapter 9](#9-replication-the-raft-runtime-and-cluster-mode)). A restarted node starts from the larger of the stored commit index and the store's applied index, and learns the rest from the leader.

**How it is tested** ([TESTING.md](TESTING.md#raft-deterministic-simulation)):
- **Unit tests** check each rule on hand-built inputs.
- **A deterministic simulator** runs thousands of seeded, fault-injected cluster runs and checks Raft's safety properties after every step.
- **Scenario tests** steer the classic cases by hand, Figure 8 among them.
- **Seven deliberately planted bugs** in the core are each caught.

**Alternatives.**
- **Threads and timers inside the Raft code**, as most course implementations do it. That is quicker to write, but the outcome depends on thread scheduling. A bug seen once in a thousand runs can't be replayed, and tests have to sleep.
- **Multi-Paxos** gives the same guarantees, but the paper leaves the log and leader election to the implementer. Raft's single leader with a log maps directly onto a replicated write-ahead log.
- **Lease-based reads** (etcd's `ReadOnlyLeaseBased`) skip the round trip per batch of reads. They are correct only while clocks drift less than the lease margin. ReadIndex costs one heartbeat round and assumes nothing about clocks.
- **Testing real processes over a real network**, Jepsen style, is closer to production but slow and not reproducible. The simulator runs 10,000 seeds of 2,000 steps each in 16 seconds and replays any failure from its seed. Real nodes over TCP are tested as well (chapter 9), but for behaviour under failover, not for rare interleavings.

**Trade-offs and limits.**
- **Static membership:** the voters are fixed in the configuration. There is no leadership transfer and there are no learners.
- **No log compaction or snapshots:** the log grows without bound, and a far-behind follower catches up from the start of the log.
- **One leader for all writes:** a write costs a round trip to a majority, and the cluster takes writes at one node's rate.
- **Every round of messages waits for a disk write:** a Ready is persisted before its messages go out. The runtime takes up to 1,024 queued events per Ready, so a burst of writes shares one sync.

## 9. Replication: the Raft runtime and cluster mode

**Problem.** Chapter 8's core only decides. To replicate the store, something has to run it: a thread with a clock, a log on disk, a network, and a server that turns client commands into proposals and replies once they apply. The server's event loop, pipelining and reply order from chapter 7 must keep working, and the replicated store must not pay for durability twice.

**Layers.** Three packages, wired so that each knows as little as possible about the others:

```mermaid
flowchart LR
    client["Redis client"] -- RESP --> conn["Connection<br/>FIFO of reply slots"]
    conn -- "write(args) · readBarrier()" --> node["ClusterNode<br/>(the Cluster interface)"]
    node -- "propose · readIndex" --> rs["RaftServer thread<br/>RaftCore"]
    rs -- "persist" --> log[("Raft log<br/>FileRaftStorage")]
    rs -- "send" --> tcp["TcpTransport"]
    tcp <-->|"AppendEntries · votes"| peers["other nodes"]
    rs -- "apply" --> sm["KvStateMachine"]
    sm --> store[("LsmStore<br/>SyncPolicy.NONE")]
    conn -- "GET after the barrier" --> store
```

- `server` knows only the [`Cluster`](../core/src/main/java/io/github/surya_8143/lsmkv/server/Cluster.java) interface: a write or a read barrier returns a future of RESP bytes. It never imports `raft`.
- `raft` reaches the store only through `WriteCommands`, the same code the single-node server runs, so `SET k v NX` means the same thing in both modes.
- `cluster` ([`ClusterNode`](../core/src/main/java/io/github/surya_8143/lsmkv/cluster/ClusterNode.java)) opens the store, the Raft log and the transport, and maps Raft's failures to replies.

**The Raft thread** ([RaftServer.java:228](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftServer.java#L228)):
- **One thread owns the core.** Everything reaches it through one bounded queue: messages from the transport, proposals, reads and a stop request. Ticks come from the queue's poll deadline, every 10 ms by default (`--tick-ms`), so elections time out after 100–200 ms. Time lost to a stall, such as a GC pause, is dropped rather than replayed as a burst of ticks that could start an election the moment the thread resumes.
- **Each round** takes up to 1,024 waiting events, ticks if due, then handles every Ready in the order the core requires ([RaftServer.java:300](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftServer.java#L300)): persist, send, apply, answer reads, advance. Proposals that arrive together are persisted with one log sync and travel in shared messages. This is group commit, as in chapters 2 and 7.
- **A write is answered when its entry applies.** Its future is filed under the index and term the proposal got. When an entry applies at that index with the same term, the future gets the state machine's reply. If the term differs, a new leader overwrote the entry, and the future fails with NOTLEADER. So a reply means the write is committed and in the local store.
- **A read** gets a read index from the core (chapter 8's ReadIndex). Once a majority confirms it, the read waits in a priority queue until the node has applied that far. The core drops pending reads silently when it loses leadership, so after each round the thread fails them itself if the role or term changed.
- **Any exception stops the node:** a failed fsync, a corrupt log entry, a store that can't write. Every waiting request fails, and `lsm-kv node` exits with status 1. As with the server's failed fsync, a node that can't trust its disk must not keep voting.

**One fsync per write, not two** ([KvStateMachine.java:71](../core/src/main/java/io/github/surya_8143/lsmkv/raft/KvStateMachine.java#L71)):
- **The problem is double logging.** The Raft log is already a write-ahead log, and the store has its own. Syncing both would double the cost of every write.
- **The store runs with `SyncPolicy.NONE`;** only the Raft log is synced. Applying entry *i* writes the command's effects and `\0raft/applied = i` in one `WriteBatch`, so the store's applied index can never be ahead of, or behind, its data. If a crash loses unsynced store writes, the applied index goes back with them, and the node re-applies those entries from its log.
- **Re-applying is exact, not merely idempotent.** The store after a crash is the state as of its applied index, so each entry runs again against the same data it saw the first time and gives the same result. `SET k v NX` and `DEL` behave too.
- **Commit is saved lazily** ([RaftServer.java:332](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftServer.java#L332)). The hard state is rewritten only when the term or vote changes. A Ready that only moves the commit index costs no sync, and replacing the hard state costs a temporary file, a rename and a directory sync. On this machine a save of the log alone took 0.38–0.59 ms; with the hard state, 2.06–2.38 ms. A restarted node starts from the larger of the stored commit index and the store's applied index, and the leader tells it the rest.
- **Commands are checked twice, with the same code.** The server validates a write before proposing it, so the log rarely holds a command that fails. If the store refuses one at apply time anyway (a key over the size limit, say), every node records the index without the effects and replies with the same error, so the replicas still agree.

**Transport** ([`TcpTransport`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/TcpTransport.java); the byte format is in [FORMATS.md](FORMATS.md#raft-messages)):
- **The Raft thread never waits on the network.** `send` offers the message to the peer's queue (4,096 messages) and returns. When the queue is full the message is dropped, which Raft tolerates: heartbeats and flow control resend what still matters.
- **One sender thread per peer** owns an outbound connection, so a pair of nodes uses one connection each way. A failed connect or write drops what is queued and retries after a backoff that doubles from 50 ms to 1 s.
- **A peer that stops reading** would leave its sender blocked in `write` forever. If the queue has been full with no progress for 5 s, the next send closes the socket, which unblocks the writer.
- **Limits:** a frame may carry at most 65 MiB, and a malformed one closes its connection. A command must fit in one log record, so the server refuses a bigger one before proposing it. Otherwise the log save would fail and stop the node.

**Cluster mode in the server** ([Connection.java:190](../core/src/main/java/io/github/surya_8143/lsmkv/server/Connection.java#L190)):
- **Three kinds of command.** Local ones (`PING`, `INFO`, ...) run at once. Writes (`SET`, `DEL`, `MSET`) are validated and proposed. Reads (`GET`, `MGET`, `EXISTS`, `RANGE`) wait for a read barrier, then run against the local store.
- **A FIFO of reply slots per connection.** Futures complete on the Raft thread, in any order. Each completion is posted to the event loop (`runOnLoop`, then `selector.wakeup()`), which fills the slot. Replies leave from the head of the FIFO only, so pipelined replies keep their order.
- **A connection sees its own writes.** A read runs only when its slot reaches the head, after every earlier write of that connection has applied. In the other direction, a write waits while an earlier read of the same connection is pending, so a pipelined `GET k` followed by `SET k v` returns the old value, as in Redis.
- **Backpressure still holds.** A connection may have 1,024 replies outstanding. Beyond that, or past the output soft limit, the server stops reading from it, as in chapter 7.
- **Followers redirect; they don't proxy.** A write or read sent to a follower gets `-NOTLEADER host:port`, the leader's client address, or `-NOTLEADER unknown` during an election, much like Redis Cluster's `MOVED`. The client reconnects and retries.
- **Every request has a 5 s deadline.** A node cut off from the majority can't answer at all. A write that times out gets `-TIMEOUT ...; the write may still take effect`, because its entry may still commit.
- **Keys starting with a zero byte are refused,** since `\0raft/applied` lives in the same keyspace. `INFO` reports the node's `role`, and its `cluster` section the term, leader, commit and applied indexes, log syncs and dropped messages.

**Measured.** In `ClusterFailoverIT`, clients wrote 10,000 keys while the leader was stopped a third of the way through:
- with the default 10 ms tick, a new leader was elected 104–483 ms after the stop, over eleven runs on this laptop and on GitHub's Linux and Windows runners;
- every acknowledged write was readable afterwards;
- the old leader, restarted, caught up to identical contents.

With the demo scripts, killing the leader process gave a new leader within a second as well. The tests now run their nodes with a 40 ms tick; the last limit below explains why.

**Alternatives.**
- **Followers proxy to the leader.** Clients would need no redirect logic, but every follower request would take an extra hop, and the follower would hold requests on the leader's behalf. Redirecting is simpler and is what Redis Cluster does.
- **Lease reads or follower reads.** Both are cheaper, but they rely on clock bounds or give up linearizability; chapter 8 explains the ReadIndex choice.
- **Keep the store's own log durable too.** Recovery would be simpler to reason about, but every write would pay two fsyncs. The applied index inside the same batch makes the second one unnecessary.
- **Apply on a separate thread.** The Raft thread could keep replicating while the store applies. Applying is a memtable insert, so one thread is simpler and fast enough.
- **gRPC or Netty for the transport:** runtime dependencies, which the project rules out.

**Trade-offs and limits.**
- **No snapshots.** The Raft log grows forever, and a new or wiped node replays it from the start. A restarted node re-applies only what its store lost.
- **Static membership.** Nodes can't be added or removed while the cluster runs.
- **No client de-duplication.** A write retried after a timeout can apply twice. `SET`, `DEL` and `MSET` reach the same final state either way, but a retried `SET NX` may answer nil for a write that took effect.
- **All reads and writes go through the leader;** followers only redirect.
- **No authentication or TLS,** on the client port or the Raft port.
- **Fast elections assume a fast disk.** The Raft thread can't send heartbeats or answer them while it waits for an fsync. If one fsync takes longer than the 100–200 ms election timeout, the other nodes elect a new leader, or a leader that hears from no majority in time steps down. Nothing is lost, but clients see a needless failover. GitHub's Windows runners caused exactly this in a test, so the tests use a 40 ms tick (0.4–0.8 s), and `--tick-ms` raises it for slow disks. etcd defaults to a 1 s election timeout for the same reason. A leader could also write its log while replicating, as the Raft thesis allows (§10.2.1), to keep its own fsync off the critical path.
