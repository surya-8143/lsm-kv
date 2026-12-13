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
