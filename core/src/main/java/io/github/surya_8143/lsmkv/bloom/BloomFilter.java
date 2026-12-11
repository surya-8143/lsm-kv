package io.github.surya_8143.lsmkv.bloom;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.Crc;
import io.github.surya_8143.lsmkv.util.Murmur3;

/**
 * A table's Bloom filter: a bit array that answers "is this key possibly in the table?".
 *
 * <p>{@link #mightContain} returning {@code false} is certain: the key was never added, so the
 * lookup can skip the table without reading a data block. {@code true} may be a false positive,
 * with probability about {@code (1 - e^(-kn/m))^k}: 0.82% at 10 bits per key with {@code k = 7}.
 * There are never false negatives. Built by {@link BloomFilterBuilder}; immutable and thread-safe.
 */
public final class BloomFilter {

    /** The largest bit count the {@code numBits u32} field can hold, as a multiple of 64. */
    static final long MAX_BITS = 0xFFFF_FFC0L;

    private final long[] words;
    private final long numBits;
    private final int hashCount;

    private BloomFilter(long[] words, long numBits, int hashCount) {
        this.words = words;
        this.numBits = numBits;
        this.hashCount = hashCount;
    }

    /**
     * Decodes and verifies a filter written by {@link BloomFilterBuilder#build}.
     *
     * @throws CorruptionException if the checksum or the header is invalid
     */
    public static BloomFilter decode(byte[] data) throws CorruptionException {
        if (data.length < 5 + 8 + 4) {
            throw new CorruptionException("bloom block of %d bytes is too short".formatted(data.length));
        }
        if (Coding.getU32(data, data.length - 4) != Crc.crc32c(data, 0, data.length - 4)) {
            throw new CorruptionException("bloom block checksum mismatch");
        }
        long numBits = Integer.toUnsignedLong(Coding.getU32(data, 0));
        int k = data[4] & 0xFF;
        if (numBits == 0 || numBits % 64 != 0 || k < 1 || k > 30 || 5 + numBits / 8 + 4 != data.length) {
            throw new CorruptionException("bloom block header is invalid: %d bits, k = %d".formatted(numBits, k));
        }
        long[] words = new long[(int) (numBits / 64)];
        for (int i = 0; i < words.length; i++) {
            words[i] = Coding.getU64(data, 5 + 8 * i);
        }
        return new BloomFilter(words, numBits, k);
    }

    /** Returns false only if {@code key} was definitely never added. */
    public boolean mightContain(byte[] key) {
        long[] h = Murmur3.hash128(key, 0);
        for (int i = 0; i < hashCount; i++) {
            long bit = Long.remainderUnsigned(h[0] + i * h[1], numBits);
            if ((words[(int) (bit >>> 6)] & (1L << bit)) == 0) {
                return false;
            }
        }
        return true;
    }

    /** Returns the size of the bit array. */
    public long numBits() {
        return numBits;
    }

    /** Returns {@code k}, the number of bits set and checked per key. */
    public int hashCount() {
        return hashCount;
    }
}
