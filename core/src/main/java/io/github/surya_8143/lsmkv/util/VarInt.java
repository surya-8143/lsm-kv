package io.github.surya_8143.lsmkv.util;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.nio.ByteBuffer;

/**
 * Unsigned LEB128 variable-length integers, the encoding used for every length field on disk.
 *
 * <p>A value is split into 7-bit groups, least significant group first. Each group is stored in
 * one byte whose high bit (0x80) says "more bytes follow". Small numbers, which most lengths are,
 * take one byte: 0-127 fit in 1 byte, 128-16383 in 2. A full 32-bit value takes at most 5 bytes
 * and a 64-bit value at most 10.
 *
 * <pre>
 *   300 = 0b10_0101100  →  [1_0101100] [0_0000010]  =  0xAC 0x02
 * </pre>
 *
 * <p>All values are treated as <em>unsigned</em>: the int {@code -1} means 2<sup>32</sup>-1 and
 * encodes in 5 bytes. Readers reject input that is truncated, longer than 5 (int) or 10 (long)
 * bytes, or sets bits beyond 32 or 64. Non-minimal encodings such as {@code 0x80 0x00} for zero
 * are accepted, as in protobuf; the writer never produces them.
 */
public final class VarInt {

    /** The longest encoding of a 32-bit value. */
    public static final int MAX_INT_BYTES = 5;

    /** The longest encoding of a 64-bit value. */
    public static final int MAX_LONG_BYTES = 10;

    private VarInt() {}

    /** Returns the number of bytes {@link #writeInt} uses for {@code value}, read as unsigned. */
    public static int intSize(int value) {
        int bits = 32 - Integer.numberOfLeadingZeros(value);
        return Math.max(1, (bits + 6) / 7);
    }

    /** Returns the number of bytes {@link #writeLong} uses for {@code value}, read as unsigned. */
    public static int longSize(long value) {
        int bits = 64 - Long.numberOfLeadingZeros(value);
        return Math.max(1, (bits + 6) / 7);
    }

    /**
     * Writes {@code value}, read as unsigned, at the buffer's position.
     *
     * @throws java.nio.BufferOverflowException if fewer than {@link #intSize} bytes remain
     */
    public static void writeInt(ByteBuffer dst, int value) {
        while ((value & ~0x7F) != 0) {
            dst.put((byte) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        dst.put((byte) value);
    }

    /**
     * Writes {@code value}, read as unsigned, at the buffer's position.
     *
     * @throws java.nio.BufferOverflowException if fewer than {@link #longSize} bytes remain
     */
    public static void writeLong(ByteBuffer dst, long value) {
        while ((value & ~0x7FL) != 0) {
            dst.put((byte) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        dst.put((byte) value);
    }

    /**
     * Reads an unsigned 32-bit value at the buffer's position and advances past it.
     *
     * @throws CorruptionException if the input is truncated, longer than 5 bytes, or overflows 32 bits
     */
    public static int readInt(ByteBuffer src) throws CorruptionException {
        int result = 0;
        for (int shift = 0; shift < 32; shift += 7) {
            if (!src.hasRemaining()) {
                throw new CorruptionException("truncated varint");
            }
            int b = src.get() & 0xFF;
            if (shift == 28) {
                // The 5th byte may only carry bits 28-31.
                if ((b & 0x80) != 0) {
                    throw new CorruptionException("varint32 longer than 5 bytes");
                }
                if ((b & 0x70) != 0) {
                    throw new CorruptionException("varint32 overflows 32 bits");
                }
            }
            result |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
        }
        throw new AssertionError("unreachable: the 5th byte always returns or throws");
    }

    /**
     * Reads an unsigned 64-bit value at the buffer's position and advances past it.
     *
     * @throws CorruptionException if the input is truncated, longer than 10 bytes, or overflows 64 bits
     */
    public static long readLong(ByteBuffer src) throws CorruptionException {
        long result = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            if (!src.hasRemaining()) {
                throw new CorruptionException("truncated varint");
            }
            int b = src.get() & 0xFF;
            if (shift == 63) {
                // The 10th byte may only carry bit 63.
                if ((b & 0x80) != 0) {
                    throw new CorruptionException("varint64 longer than 10 bytes");
                }
                if ((b & 0x7E) != 0) {
                    throw new CorruptionException("varint64 overflows 64 bits");
                }
            }
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
        }
        throw new AssertionError("unreachable: the 10th byte always returns or throws");
    }
}
