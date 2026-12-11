package io.github.surya_8143.lsmkv;

import java.io.IOException;

/**
 * A persistent, ordered key-value store over byte-array keys and values.
 *
 * <p>Keys are ordered unsigned-lexicographically. A key is 1 byte to {@link Options#maxKeySize()}
 * long and a value 0 bytes to {@link Options#maxValueSize()}; {@code null} arguments throw
 * {@link NullPointerException} and out-of-range sizes {@link IllegalArgumentException}. The store
 * copies arrays passed in and returns copies, so callers may reuse or modify their arrays freely.
 * Implementations are thread-safe. Calls on a closed store throw {@link IllegalStateException}.
 */
public interface KvStore extends AutoCloseable {

    /** Maps {@code key} to {@code value}, replacing any existing value. */
    void put(byte[] key, byte[] value) throws IOException;

    /** Returns the value for {@code key}, or {@code null} if the key is absent. */
    byte[] get(byte[] key) throws IOException;

    /** Removes {@code key}. Deleting an absent key is not an error. */
    void delete(byte[] key) throws IOException;

    /**
     * Applies every operation in {@code batch}, in order, atomically: readers and crash recovery
     * see all of them or none. If any operation is invalid, nothing is applied.
     */
    void write(WriteBatch batch) throws IOException;

    /** Like {@link #write(WriteBatch)}, with per-write options such as forcing an fsync. */
    void write(WriteBatch batch, WriteOptions options) throws IOException;

    /**
     * Returns an iterator over the live entries with {@code startInclusive <= key < endExclusive}, in
     * key order. A {@code null} bound is unbounded. The iterator must be closed. Scans are weakly
     * consistent: writes made while a scan is open may or may not be visible to it.
     */
    KvIterator scan(byte[] startInclusive, byte[] endExclusive) throws IOException;

    /** Forces every acknowledged write to stable storage, whatever the sync policy. */
    void syncWal() throws IOException;

    /** Returns live counters describing the store's activity. */
    Stats stats();

    /** Closes the store, making acknowledged writes durable first. Idempotent. */
    @Override
    void close() throws IOException;
}
