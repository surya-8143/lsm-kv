package io.github.surya_8143.lsmkv.util;

/**
 * MurmurHash3, x64 128-bit variant (Austin Appleby, public domain), written from the reference
 * algorithm.
 *
 * <p>The input is mixed 16 bytes at a time into two 64-bit lanes ({@code h1}, {@code h2}) with
 * multiplies by odd constants and rotations; the 0-15 leftover bytes are folded in; then the
 * {@code fmix64} finalizer scrambles each lane so that every input bit affects every output bit
 * (avalanche). It is fast and well distributed but <em>not</em> cryptographic: fine for Bloom filters
 * and hash tables, wrong for anything an attacker can exploit.
 *
 * <p>Bytes are read little-endian, as in the reference implementation, so results match other
 * implementations (Guava's {@code Hashing.murmur3_128} is the cross-check in the tests). The seed is
 * treated as an unsigned 32-bit value, as in the reference C code.
 */
public final class Murmur3 {

    private static final long C1 = 0x87c3_7b91_1142_53d5L;
    private static final long C2 = 0x4cf5_ad43_2745_937fL;

    private Murmur3() {}

    /** Returns the 128-bit hash of {@code data} as {@code {h1, h2}}. */
    public static long[] hash128(byte[] data, int seed) {
        int length = data.length;
        long h1 = Integer.toUnsignedLong(seed);
        long h2 = h1;

        int blocks = length / 16;
        for (int i = 0; i < blocks; i++) {
            long k1 = getLongLittleEndian(data, i * 16);
            long k2 = getLongLittleEndian(data, i * 16 + 8);

            k1 *= C1;
            k1 = Long.rotateLeft(k1, 31);
            k1 *= C2;
            h1 ^= k1;
            h1 = Long.rotateLeft(h1, 27);
            h1 += h2;
            h1 = h1 * 5 + 0x52dc_e729;

            k2 *= C2;
            k2 = Long.rotateLeft(k2, 33);
            k2 *= C1;
            h2 ^= k2;
            h2 = Long.rotateLeft(h2, 31);
            h2 += h1;
            h2 = h2 * 5 + 0x3849_5ab5;
        }

        int tail = blocks * 16;
        int remaining = length & 15;
        long k1 = 0;
        long k2 = 0;
        if (remaining > 8) {
            for (int i = remaining - 1; i >= 8; i--) {
                k2 ^= (long) (data[tail + i] & 0xFF) << (8 * (i - 8));
            }
            k2 *= C2;
            k2 = Long.rotateLeft(k2, 33);
            k2 *= C1;
            h2 ^= k2;
        }
        if (remaining > 0) {
            for (int i = Math.min(remaining, 8) - 1; i >= 0; i--) {
                k1 ^= (long) (data[tail + i] & 0xFF) << (8 * i);
            }
            k1 *= C1;
            k1 = Long.rotateLeft(k1, 31);
            k1 *= C2;
            h1 ^= k1;
        }

        h1 ^= length;
        h2 ^= length;
        h1 += h2;
        h2 += h1;
        h1 = fmix64(h1);
        h2 = fmix64(h2);
        h1 += h2;
        h2 += h1;
        return new long[] {h1, h2};
    }

    private static long fmix64(long k) {
        k ^= k >>> 33;
        k *= 0xff51_afd7_ed55_8ccdL;
        k ^= k >>> 33;
        k *= 0xc4ce_b9fe_1a85_ec53L;
        k ^= k >>> 33;
        return k;
    }

    private static long getLongLittleEndian(byte[] data, int offset) {
        long value = 0;
        for (int i = 7; i >= 0; i--) {
            value = value << 8 | (data[offset + i] & 0xFF);
        }
        return value;
    }
}
