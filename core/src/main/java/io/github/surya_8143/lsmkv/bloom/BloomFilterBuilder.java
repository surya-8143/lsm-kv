package io.github.surya_8143.lsmkv.bloom;

import io.github.surya_8143.lsmkv.util.ByteArrayBuilder;
import io.github.surya_8143.lsmkv.util.Murmur3;
import java.util.Arrays;

/**
 * Collects the keys of one table and builds its {@link BloomFilter}.
 *
 * <p>Each key is hashed once with 128-bit Murmur3 into {@code (h1, h2)}, and only the pair is kept
 * (16 bytes per key) until {@link #build}, when the filter's size is known. The {@code k} bit
 * positions are then {@code (h1 + i·h2) mod m} for {@code i = 0..k-1}: Kirsch and Mitzenmacher
 * showed that two independent hashes combined this way give the same false-positive rate as
 * {@code k} independent hash functions, at the cost of one hash computation.
 */
public final class BloomFilterBuilder {

    private long[] hashes = new long[128];
    private int count;

    /** Creates an empty builder. */
    public BloomFilterBuilder() {}

    /** Adds a key; tombstones must be added too. */
    public void add(byte[] key) {
        if (2 * count + 2 > hashes.length) {
            hashes = Arrays.copyOf(hashes, hashes.length * 2);
        }
        long[] h = Murmur3.hash128(key, 0);
        hashes[2 * count] = h[0];
        hashes[2 * count + 1] = h[1];
        count++;
    }

    /** Returns the number of keys added. */
    public int size() {
        return count;
    }

    /**
     * Builds the encoded filter: {@code m = max(64, n · bitsPerKey)} bits rounded up to a multiple of 64,
     * and {@code k = round(bitsPerKey · ln 2)} hashes clamped to [1, 30], the {@code k} that minimizes
     * the false-positive rate {@code (1 - e^(-kn/m))^k}.
     *
     * <pre>
     *   | numBits u32 | k u8 | u64 words × numBits/64 | crc32c u32 |
     * </pre>
     */
    public byte[] build(int bitsPerKey) {
        if (bitsPerKey < 1) {
            throw new IllegalArgumentException("bitsPerKey must be >= 1, got " + bitsPerKey);
        }
        long bits = Math.max(64, (long) count * bitsPerKey);
        bits = (bits + 63) / 64 * 64;
        if (bits > BloomFilter.MAX_BITS) {
            throw new IllegalStateException("too many keys for one filter: " + count);
        }
        int k = (int) Math.max(1, Math.min(30, Math.round(bitsPerKey * Math.log(2))));
        long[] words = new long[(int) (bits / 64)];
        for (int i = 0; i < count; i++) {
            long h1 = hashes[2 * i];
            long h2 = hashes[2 * i + 1];
            for (int j = 0; j < k; j++) {
                long bit = Long.remainderUnsigned(h1 + j * h2, bits);
                words[(int) (bit >>> 6)] |= 1L << bit;
            }
        }
        ByteArrayBuilder out = new ByteArrayBuilder(5 + words.length * 8 + 4);
        out.appendU32((int) bits).appendU8(k);
        for (long word : words) {
            out.appendU64(word);
        }
        out.appendU32(out.crc32c());
        return out.toByteArray();
    }
}
