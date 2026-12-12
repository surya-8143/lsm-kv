package io.github.surya_8143.lsmkv.memtable;

import java.util.Objects;

/**
 * The in-memory write buffer of the LSM-tree: the newest writes, sorted by key.
 *
 * <p>Every write lands here first (after the write-ahead log, from Phase 2). When the table grows
 * past {@code Options.memtableSize} it is frozen and flushed to an immutable sorted file on disk,
 * and a fresh memtable takes its place. Because the table is already sorted, flushing is a single
 * sequential pass.
 *
 * <p>A delete stores a {@link Value#TOMBSTONE} rather than removing the key, so {@link #get} has
 * three outcomes: a value, a tombstone ("deleted, stop looking"), or {@code null} ("unknown here,
 * check older data").
 *
 * <p>Arrays are stored without copying; callers hand over ownership. One thread at a time may write
 * ({@link #put}, {@link #delete}); any number may read ({@link #get}, iterators) concurrently,
 * without a lock. See {@link SkipList} for why that is safe.
 */
public final class MemTable {

    private final SkipList table;

    /** Creates an empty memtable. */
    public MemTable() {
        this(new SkipList());
    }

    MemTable(SkipList table) {
        this.table = Objects.requireNonNull(table, "table");
    }

    /** Maps {@code key} to {@code value}, replacing anything stored for the key. */
    public void put(byte[] key, byte[] value) {
        table.put(key, Value.put(value));
    }

    /** Records that {@code key} is deleted, whether or not this table has seen it before. */
    public void delete(byte[] key) {
        table.put(key, Value.TOMBSTONE);
    }

    /** Returns the value or tombstone stored for {@code key}, or {@code null} if this table has none. */
    public Value get(byte[] key) {
        return table.get(key);
    }

    /** Returns an unpositioned cursor over every entry, tombstones included. */
    public MemTableIterator iterator() {
        return new MemTableIterator(table);
    }

    /** Returns the estimated memory used; compared with {@code Options.memtableSize}. */
    public long approximateBytes() {
        return table.approximateBytes();
    }

    /** Returns the number of distinct keys, tombstones included. */
    public int size() {
        return table.size();
    }

    /** Returns whether the table holds no entries. */
    public boolean isEmpty() {
        return table.isEmpty();
    }
}
