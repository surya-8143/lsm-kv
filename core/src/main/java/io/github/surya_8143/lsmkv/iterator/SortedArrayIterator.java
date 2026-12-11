package io.github.surya_8143.lsmkv.iterator;

import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A cursor over entries copied into arrays: a frozen snapshot of part of another source.
 *
 * <p>Scans use it for the active memtable, which a writer may change while the scan is open: the
 * scan copies its range out while holding the memtable lock, then reads the copy without any lock.
 * (Phase 5.4 makes the memtable safe to read concurrently and removes the copy.)
 */
public final class SortedArrayIterator implements InternalIterator {

    private final byte[][] keys;
    private final Value[] values;
    private int position;

    private SortedArrayIterator(byte[][] keys, Value[] values) {
        this.keys = keys;
        this.values = values;
        this.position = keys.length;
    }

    /**
     * Copies the entries of {@code source} in {@code [startInclusive, endExclusive)} ({@code null} =
     * unbounded), tombstones included, and closes {@code source}. Keys and values are shared, not
     * cloned: both are immutable once in a memtable.
     */
    public static SortedArrayIterator copyOf(InternalIterator source, byte[] startInclusive, byte[] endExclusive)
            throws IOException {
        List<byte[]> keys = new ArrayList<>();
        List<Value> values = new ArrayList<>();
        try (source) {
            if (startInclusive == null) {
                source.seekToFirst();
            } else {
                source.seek(startInclusive);
            }
            for (; source.isValid(); source.next()) {
                if (endExclusive != null && Bytes.compare(source.key(), endExclusive) >= 0) {
                    break;
                }
                keys.add(source.key());
                values.add(source.value());
            }
        }
        return new SortedArrayIterator(keys.toArray(byte[][]::new), values.toArray(Value[]::new));
    }

    /** Returns the number of copied entries. */
    public int size() {
        return keys.length;
    }

    @Override
    public boolean isValid() {
        return position < keys.length;
    }

    @Override
    public void seekToFirst() {
        position = 0;
    }

    @Override
    public void seek(byte[] target) {
        int lo = 0;
        int hi = keys.length;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (Bytes.compare(keys[mid], target) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        position = lo;
    }

    @Override
    public void next() {
        checkValid();
        position++;
    }

    @Override
    public byte[] key() {
        checkValid();
        return keys[position];
    }

    @Override
    public Value value() {
        checkValid();
        return values[position];
    }

    @Override
    public void close() {
        position = keys.length;
    }

    private void checkValid() {
        if (!isValid()) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
    }
}
