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
