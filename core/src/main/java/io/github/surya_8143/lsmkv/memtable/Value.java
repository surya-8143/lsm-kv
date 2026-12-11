package io.github.surya_8143.lsmkv.memtable;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.Arrays;
import java.util.Objects;

/**
 * What the store holds for a key: either a value written by {@code put} or a <em>tombstone</em>
 * written by {@code delete}.
 *
 * <p>An LSM-tree never updates data in place, so a delete can't simply remove the key: older copies
 * may still sit in files on disk. Instead it writes a tombstone, a marker that shadows every older
 * value for the key. Readers treat a tombstone as "not found", and compaction eventually drops the
 * tombstone together with the values it hides.
 *
 * <p>The array is not copied. Whoever creates a {@code Value} hands over ownership of {@code bytes}
 * and must not modify it afterwards.
 *
 * @param bytes the value's bytes; always empty for a tombstone
 * @param tombstone whether this marks a deleted key
 */
public record Value(byte[] bytes, boolean tombstone) {

    /** The marker for a deleted key. */
    public static final Value TOMBSTONE = new Value(Bytes.EMPTY, true);

    /** Validates the components. */
    public Value {
        Objects.requireNonNull(bytes, "bytes");
        if (tombstone && bytes.length != 0) {
            throw new IllegalArgumentException("a tombstone carries no bytes");
        }
    }

    /** Returns a live value holding {@code bytes}, which the caller must no longer modify. */
    public static Value put(byte[] bytes) {
        return new Value(bytes, false);
    }

    /** Compares by contents, not by array identity. */
    @Override
    public boolean equals(Object other) {
        return other instanceof Value v && tombstone == v.tombstone && Arrays.equals(bytes, v.bytes);
    }

    @Override
    public int hashCode() {
        return 31 * Arrays.hashCode(bytes) + Boolean.hashCode(tombstone);
    }

    @Override
    public String toString() {
        return tombstone ? "TOMBSTONE" : "PUT(" + Bytes.describe(bytes) + ")";
    }
}
