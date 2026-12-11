package io.github.surya_8143.lsmkv.util;

import java.util.Arrays;
import java.util.zip.CRC32C;

/**
 * A growable byte array for assembling on-disk structures (blocks, index blocks, manifests).
 * Integers are written big-endian and lengths as unsigned LEB128, matching {@link Coding} and
 * {@link VarInt}. Not thread-safe.
 */
public final class ByteArrayBuilder {

    private byte[] buf;
    private int size;

    /** Creates an empty builder with room for {@code initialCapacity} bytes before it grows. */
    public ByteArrayBuilder(int initialCapacity) {
        buf = new byte[Math.max(1, initialCapacity)];
    }

    /** Appends one byte, the low 8 bits of {@code value}. */
    public ByteArrayBuilder appendU8(int value) {
        ensure(1);
        buf[size++] = (byte) value;
        return this;
    }

    /** Appends a big-endian 32-bit value. */
    public ByteArrayBuilder appendU32(int value) {
        ensure(4);
        Coding.putU32(buf, size, value);
        size += 4;
        return this;
    }

    /** Appends a big-endian 64-bit value. */
    public ByteArrayBuilder appendU64(long value) {
        ensure(8);
        Coding.putU64(buf, size, value);
        size += 8;
        return this;
    }

    /** Appends {@code value}, read as unsigned, as a LEB128 varint. */
    public ByteArrayBuilder appendVarInt(int value) {
        ensure(VarInt.MAX_INT_BYTES);
        while ((value & ~0x7F) != 0) {
            buf[size++] = (byte) ((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        buf[size++] = (byte) value;
        return this;
    }

    /** Appends {@code value}, read as unsigned, as a LEB128 varint. */
    public ByteArrayBuilder appendVarLong(long value) {
        ensure(VarInt.MAX_LONG_BYTES);
        while ((value & ~0x7FL) != 0) {
            buf[size++] = (byte) ((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        buf[size++] = (byte) value;
        return this;
    }

    /** Appends all of {@code bytes}. */
    public ByteArrayBuilder append(byte[] bytes) {
        return append(bytes, 0, bytes.length);
    }

    /** Appends {@code length} bytes of {@code bytes} starting at {@code offset}. */
    public ByteArrayBuilder append(byte[] bytes, int offset, int length) {
        ensure(length);
        System.arraycopy(bytes, offset, buf, size, length);
        size += length;
        return this;
    }

    /** Returns the number of bytes appended. */
    public int size() {
        return size;
    }

    /** Returns the CRC-32C of everything appended so far. */
    public int crc32c() {
        CRC32C crc = new CRC32C();
        crc.update(buf, 0, size);
        return (int) crc.getValue();
    }

    /** Returns a copy of the contents. */
    public byte[] toByteArray() {
        return Arrays.copyOf(buf, size);
    }

    /** Empties the builder, keeping its capacity. */
    public void reset() {
        size = 0;
    }

    private void ensure(int extra) {
        if (size + extra > buf.length) {
            buf = Arrays.copyOf(buf, Math.max(buf.length * 2, size + extra));
        }
    }
}
