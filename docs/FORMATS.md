# On-disk formats

Every byte LSM-KV writes, field by field. Conventions throughout:
- Fixed-width integers (`u8`, `u32`, `u64`) are **big-endian**.
- Lengths are unsigned **LEB128 varints**: 7 bits per byte, least significant group first, high bit set on every byte but the last. 0–127 take 1 byte; a 32-bit value takes at most 5 bytes and a 64-bit value at most 10.
- Every record and block carries a **CRC-32C** checksum.
- Keys sort **unsigned-lexicographically** (`Arrays.compareUnsigned`, like C's `memcmp`).

Sections marked *(planned)* describe formats from later phases; the rest are implemented.

## Files in a store directory

| Name | Contents |
|---|---|
| `000041.log` | Write-ahead log number 41: framed records, each one `WriteBatch` |
| `000042.sst` | Sorted table number 42 *(planned, Phase 3)* |
| `MANIFEST` | The live tables per level, plus counters *(planned, Phase 3)* |
| `MANIFEST.tmp` | A MANIFEST being written; renamed over `MANIFEST` when complete *(planned)* |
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

## SSTable, MANIFEST and Raft files *(planned)*

These follow plan §6 and will be documented here as they are implemented in Phases 3 and 8.
