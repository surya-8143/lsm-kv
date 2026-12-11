package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.Arrays;
import java.util.Objects;

/**
 * One key-value pair returned by a scan. The arrays are copies the caller owns.
 *
 * @param key the key
 * @param value the value
 */
public record KvEntry(byte[] key, byte[] value) {

    /** Validates the components. */
    public KvEntry {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
    }

    /** Compares by contents, not by array identity. */
    @Override
    public boolean equals(Object other) {
        return other instanceof KvEntry e && Arrays.equals(key, e.key) && Arrays.equals(value, e.value);
    }

    @Override
    public int hashCode() {
        return 31 * Arrays.hashCode(key) + Arrays.hashCode(value);
    }

    @Override
    public String toString() {
        return Bytes.describe(key) + "=" + Bytes.describe(value);
    }
}
