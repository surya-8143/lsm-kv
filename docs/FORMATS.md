# On-disk formats

Every byte LSM-KV writes, field by field. Conventions throughout:
- Fixed-width integers (`u8`, `u32`, `u64`) are **big-endian**.
- Lengths are unsigned **LEB128 varints**: 7 bits per byte, least significant group first, high bit set on every byte but the last. 0–127 take 1 byte; a 32-bit value takes at most 5 bytes and a 64-bit value at most 10.
- Every record and block carries a **CRC-32C** checksum.
- Keys sort **unsigned-lexicographically** (`Arrays.compareUnsigned`, like C's `memcmp`).

Sections marked *(planned)* describe formats from later phases; the rest are implemented. `java -jar core/target/lsm-kv-core-*.jar dump-sst <file>` and `dump-manifest <dir>` print any of them.

## Files in a store directory

| Name | Contents |
|---|---|
| `000041.log` | Write-ahead log number 41: framed records, each one `WriteBatch` |
| `000042.sst` | Sorted table (SSTable) number 42: immutable once written |
| `MANIFEST` | The live tables per level, the log number and the file counter |
| `MANIFEST.tmp` | A MANIFEST being written; renamed over `MANIFEST` when complete |
| `LOCK` | Locked with an OS file lock while a process has the store open |

Logs and tables share one increasing file-number counter. Numbers are zero-padded to six digits; larger numbers keep all their digits.

## Framed record

Used by the write-ahead log, the MANIFEST and both Raft files.

```
| crc32c u32 | length u32 | payload (length bytes) |
             └──────── covered by crc32c ─────────┘
```

- `length` ≤ 64 MiB, so a corrupt length can't make a reader allocate gigabytes.
- The checksum covers the length field too, so a flipped bit in the length is detected.
- The CRC is not masked. A zero-filled region (checksum 0, length 0) never verifies, because CRC-32C of four zero bytes is `0x48674BC7`, not 0.

## Write-ahead log (`*.log`)

A sequence of framed records, appended one per group commit. Each payload is one encoded `WriteBatch` (possibly several client batches merged). Nothing else is in the file: no header, no padding.

**Reading** stops at the first record that is incomplete or fails its checksum, then scans every later byte offset for a valid frame:

| What follows the bad record | Meaning | Paranoid mode | Lenient mode |
|---|---|---|---|
| Nothing valid | A **torn tail**: the process died mid-write | Stop; recovery truncates the newest log here | Same |
| A valid frame | **Corruption**: bytes changed after being written | `CorruptionException` | Skip to the valid frame, keep reading |

A torn tail is only legitimate in the newest log. Recovery truncates it, so it never reappears in a log that is no longer the newest. A bad record in an older log is corruption.

## WriteBatch

```
| count u32 | op × count |
op = | type u8 | keyLen varint | key | (PUT only: valueLen varint | value) |
type = 1 PUT, 2 DELETE
```

Example: `put("k", "v")` then `delete("ab")`:
```
00 00 00 02   01 01 6b 01 76   02 02 61 62
count = 2     PUT "k" = "v"    DEL "ab"
```

Decoding rejects truncation, unknown types, lengths past the end and trailing bytes. Keys are 1 byte to `maxKeySize` (16 KiB default); values are 0 bytes to `maxValueSize` (4 MiB default). A batch is at most 64 MiB, the framed-record limit.

## SSTable (`*.sst`)

```
| data block × N | bloom block | index block | footer (48 B) |
```

Written once, front to back, by a flush or (from Phase 5) a compaction, fsynced, and never modified. A reader opens the footer, then the index; data blocks are read one at a time on demand.

### Data block (target 4 KiB)

```
| entry × n | restartOffset u32 × r | r u32 | crc32c u32 |
entry = | shared varint | unshared varint | valueLen varint | type u8 | key suffix (unshared bytes) | value |
type  = 0 PUT, 1 TOMBSTONE (valueLen = 0)
```

- Keys strictly increase within a block, and blocks are cut once the encoded size reaches `blockSize`.
- **Prefix compression:** `shared` is the number of leading bytes this key has in common with the previous key, and only the rest (`unshared`) is stored. Every `blockRestartInterval`-th entry (default 16) is a **restart point** with `shared = 0`.
- The restart offsets let a reader binary-search the full keys at the restart points, then decode forward at most 16 entries.
- The CRC covers every byte before it. A block is rejected before any entry is decoded if the CRC, the restart count or any restart offset is invalid.

### Bloom block

```
| numBits u32 | k u8 | u64 words × numBits/64 | crc32c u32 |
```

- `numBits = max(64, keys × bloomBitsPerKey)`, rounded up to a multiple of 64.
- `k = clamp(round(bloomBitsPerKey × ln 2), 1, 30)`.
- Bit `i` of a key is `(h1 + i·h2) mod numBits`, where `(h1, h2)` is the key's Murmur3 x64-128 hash with seed 0.
- Every key is added, tombstones included.
- Absent when `bloomBitsPerKey = 0`: then `bloomLen = 0` and `bloomOff = indexOff`.

### Index block

```
| count u32 | (keyLen varint | last key of block | offset u64 | size u32) × count | crc32c u32 |
```

One entry per data block, in order. The block that may contain a key is the first whose last key is ≥ the key, found by binary search. On open, the reader also checks that the blocks tile the data region exactly: each block starts where the previous one ended, and the last one ends at `bloomOff`.

### Footer (48 bytes, at the end of the file)

| Offset | Field | Type |
|---|---|---|
| 0 | `bloomOff` | u64 |
| 8 | `bloomLen` | u32 |
| 12 | `indexOff` | u64 |
| 20 | `indexLen` | u32 |
| 24 | `entries` | u64 |
| 32 | `version` (1) | u32 |
| 36 | CRC-32C of bytes 0–35 | u32 |
| 40 | magic `0x4C534D4B56303031` ("LSMKV001") | u64 |

A file whose last 8 bytes aren't the magic is "not an LSM-KV table". Every byte of a table is covered by a block CRC, the index CRC, the footer CRC or the magic; a test flips each byte of a table in turn and checks that a full read always detects it and never returns a wrong value.

## MANIFEST

One framed record (see above) holding the whole state:

```
| version u32 (1) | nextFile u64 | logNumber u64 | levels u8 |
| compactPointer × levels (len varint, 0 = none | key) |
| fileCount u32 | (level u8 | number u64 | size u64 | entries u64 | smallest (varint + bytes) | largest (varint + bytes)) × fileCount |
```

- `logNumber`: logs numbered below it have been flushed into tables and are not replayed; recovery deletes them.
- `nextFile`: the next file number to hand out. Recovery also raises it past any number found in the directory.
- **Replacement sequence:** write `MANIFEST.tmp` → fsync → atomic rename over `MANIFEST` → fsync the directory (Linux). A crash before the rename leaves the old MANIFEST in effect; recovery deletes the stray temp file.
- Unlike LevelDB, which appends each edit to a manifest log, the whole snapshot is rewritten. That is simpler, and cheap while the manifest is a few KB.

## Bitcask baseline (`bitcask.data`, bench module only)

The benchmark baseline [`BitcaskStore`](../bench/src/main/java/io/github/surya_8143/lsmkv/bench/baseline/BitcaskStore.java) is not part of the store. It reuses two formats from above: one file of framed records, each payload one encoded `WriteBatch`.
- **The index lives only in memory:** key → (offset, length) of its latest value in the file, rebuilt on open by reading the file from the start.
- **A delete entry** in a batch removes the key from the index.
- **Recovery:** the first record that is incomplete or fails its checksum ends the log, and the file is truncated there. Unlike the write-ahead log, there is no corruption check after it.
- **No merge:** overwritten and deleted values stay in the file, so it only grows.

The server (Phase 6) adds no on-disk format. Its wire protocol is RESP2, as specified by Redis.

## Raft files

A cluster node keeps its Raft state in `<dir>/raft/` ([`FileRaftStorage`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/FileRaftStorage.java)), next to its store. Both files use the framed records above.

```
hardstate : one framed record | term u64 | votedFor i32 (-1 = none) | commit u64 |
log       : one framed record per entry, in index order | index u64 | term u64 | command |
LOCK      : held while a node has the directory open
```

- **Replacing the hard state:**
  1. write `hardstate.tmp` and sync it;
  2. rename it over `hardstate`;
  3. sync the directory.

  A crash leaves the old or the new hard state, never a mix. A leftover `hardstate.tmp` is deleted on open.
- **The log only ever holds the current entries.** Removing a suffix, when a follower's log conflicts with its leader's, truncates the file at the first removed entry's record. The node keeps every record's offset in memory for this.
- **Each save is durable in order:** truncate, then append the new entries and sync, then replace the hard state. So the commit index on disk never points past the log.
- **The stored commit index is only a lower bound.** The runtime ([`RaftServer`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/RaftServer.java)) rewrites `hardstate` only when the term or the vote changes. Raft treats the commit index as volatile state, and a save of the log alone is about 4× cheaper (0.4-0.6 ms against 2.1-2.4 ms here). On restart the node takes the larger of the stored commit index and the store's `\0raft/applied`, and learns the rest from the leader.
- **Opening checks** every checksum. It also checks that entries run 1, 2, 3, ... with terms that never decrease, and that the commit index lies within the log. A torn last record is cut off. A damaged record followed by valid ones is corruption and fails the open.
- **An empty command is the leader's no-op.** A client command is `| argc u32 | (len varint | bytes) × argc |`, with argc ≥ 1 and no trailing bytes ([`CommandCodec`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/CommandCodec.java)): the arguments exactly as the client sent them, such as `SET k v NX`.
- **The applied index lives in the store,** under the key `\0raft/applied` (8 bytes, big-endian), written in the same atomic batch as each entry's effects. Clients can't write keys starting with a zero byte in cluster mode.

## Raft messages

Nodes talk over TCP on their Raft port ([`TcpTransport`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/TcpTransport.java)). Each node opens its own connection to each peer for what it sends, so a pair of nodes uses one connection each way. A connection carries frames, and each frame holds one message ([`MessageCodec`](../core/src/main/java/io/github/surya_8143/lsmkv/raft/MessageCodec.java)), big-endian:

```
frame             : | length u32 | message |                     (length ≤ 65 MiB)
message           : | type u8 | term u64 | from i32 | to i32 | body |
RequestVote       : | lastIndex u64 | lastTerm u64 | preVote u8 |                   type 1
RequestVoteResp   : | granted u8 | preVote u8 |                                     type 2
AppendEntries     : | prevIndex u64 | prevTerm u64 | commit u64 | readCtx u64 |      type 3
                    | count u32 | (term u64 | len varint | command) × count |
AppendEntriesResp : | success u8 | matchIndex u64 | rejectedIndex u64 |            type 4
                    | conflictIndex u64 | conflictTerm u64 | readCtx u64 |
```

- **Entries carry no index:** they run from `prevIndex + 1`, so the receiver numbers them, and an index can't disagree with its position.
- **Strict decoding.** Booleans must be 0 or 1. Terms and indexes must not be negative. Counts and lengths are checked against the bytes that are there before anything is allocated, and no bytes may follow the message.
- **A bad frame closes its connection.** The sender reconnects and Raft resends what still matters. A message addressed to another node, or sent by a node outside the cluster, is dropped.
- **No checksum or authentication:** TCP's checksum is all there is, so the Raft port belongs on a trusted network.
