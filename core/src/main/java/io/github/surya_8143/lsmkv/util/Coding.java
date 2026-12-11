package io.github.surya_8143.lsmkv.util;

import java.util.Objects;

/**
 * Fixed-width big-endian integers in byte arrays, used for fixed-size fields on disk
 * (checksums, offsets, counts, the table footer).
 *
 * <p>Big-endian means the most significant byte comes first: {@code 0x01020304} is stored as
 * {@code 01 02 03 04}. It reads naturally in a hex dump, and big-endian integer keys sort
 * numerically under unsigned byte order.
 *
 * <p>Values are unsigned on disk but returned as Java's signed {@code int} and {@code long}, which
 * hold the same bits; use {@link Integer#toUnsignedLong} where the unsigned magnitude matters.
 * Every method checks bounds before touching the array, so a failed write leaves it unchanged.
 */
public final class Coding {

    private Coding() {}

    /** Writes the low 32 bits of {@code value} big-endian at {@code dst[offset..offset+3]}. */
    public static void putU32(byte[] dst, int offset, int value) {
        Objects.checkFromIndexSize(offset, 4, dst.length);
        dst[offset] = (byte) (value >>> 24);
        dst[offset + 1] = (byte) (value >>> 16);
        dst[offset + 2] = (byte) (value >>> 8);
        dst[offset + 3] = (byte) value;
    }

    /** Reads a big-endian 32-bit value from {@code src[offset..offset+3]}. */
    public static int getU32(byte[] src, int offset) {
        Objects.checkFromIndexSize(offset, 4, src.length);
        return (src[offset] & 0xFF) << 24
                | (src[offset + 1] & 0xFF) << 16
                | (src[offset + 2] & 0xFF) << 8
                | (src[offset + 3] & 0xFF);
    }

    /** Writes {@code value} big-endian at {@code dst[offset..offset+7]}. */
    public static void putU64(byte[] dst, int offset, long value) {
        Objects.checkFromIndexSize(offset, 8, dst.length);
        putU32(dst, offset, (int) (value >>> 32));
        putU32(dst, offset + 4, (int) value);
    }

    /** Reads a big-endian 64-bit value from {@code src[offset..offset+7]}. */
    public static long getU64(byte[] src, int offset) {
        Objects.checkFromIndexSize(offset, 8, src.length);
        return (long) getU32(src, offset) << 32 | (getU32(src, offset + 4) & 0xFFFF_FFFFL);
    }
}
