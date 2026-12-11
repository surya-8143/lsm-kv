package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.Arrays;
import java.util.Objects;

/**
 * What the store knows about one table file without opening it: its number, size, key range and
 * entry count. Recorded in the MANIFEST. The key range lets a lookup skip every table that can't
 * contain its key.
 *
 * @param number the file number ({@code %06d.sst})
 * @param size the file's size in bytes
 * @param smallest the smallest key in the table
 * @param largest the largest key in the table
 * @param entries the number of entries, tombstones included
 */
public record FileMeta(long number, long size, byte[] smallest, byte[] largest, long entries) {

    /** Validates the components. */
    public FileMeta {
        Objects.requireNonNull(smallest, "smallest");
        Objects.requireNonNull(largest, "largest");
        if (Bytes.compare(smallest, largest) > 0) {
            throw new IllegalArgumentException("smallest key is after largest key in table " + number);
        }
    }

    /** Returns whether {@code key} lies within {@code [smallest, largest]}. */
    public boolean mayContain(byte[] key) {
        return Bytes.compare(smallest, key) <= 0 && Bytes.compare(key, largest) <= 0;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof FileMeta f && number == f.number && size == f.size && entries == f.entries
                && Arrays.equals(smallest, f.smallest) && Arrays.equals(largest, f.largest);
    }

    @Override
    public int hashCode() {
        return Long.hashCode(number);
    }

    @Override
    public String toString() {
        return "#%d[%s..%s, %d entries, %d B]".formatted(
                number, Bytes.describe(smallest), Bytes.describe(largest), entries, size);
    }
}
