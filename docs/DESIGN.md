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
