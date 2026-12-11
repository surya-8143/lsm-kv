/**
 * LSM-KV: a persistent, ordered key-value store built on a log-structured merge-tree.
 *
 * <p>Writes go to a write-ahead log and an in-memory skip list. Full memtables are flushed to
 * immutable sorted tables on disk, which background compaction merges level by level. This module
 * has no runtime dependencies.
 */
package io.github.surya_8143.lsmkv;
