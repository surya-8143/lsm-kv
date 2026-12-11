package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.util.ByteArrayBuilder;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.Crc;
import io.github.surya_8143.lsmkv.util.VarInt;
import java.nio.ByteBuffer;

/**
 * A table's sparse index: one entry per data block, holding the block's last key, offset and size.
 *
 * <pre>
 *   | count u32 | (keyLen varint | last key | offset u64 | size u32) × count | crc32c u32 |
 * </pre>
 *
 * <p>Because blocks are sorted and non-overlapping, the block that may contain {@code key} is the
 * first one whose last key is {@code >= key}, found by binary search over the in-memory arrays. A
 * point lookup therefore reads exactly one data block.
 */
public final class IndexBlock {

    private final byte[][] lastKeys;
    private final long[] offsets;
    private final int[] sizes;

    private IndexBlock(byte[][] lastKeys, long[] offsets, int[] sizes) {
        this.lastKeys = lastKeys;
        this.offsets = offsets;
        this.sizes = sizes;
    }

    /** Accumulates index entries while a table is written. */
    public static final class Builder {
        private final ByteArrayBuilder entries = new ByteArrayBuilder(1024);
        private int count;

        /** Records a finished data block. */
        public void add(byte[] lastKey, long offset, int size) {
            entries.appendVarInt(lastKey.length).append(lastKey).appendU64(offset).appendU32(size);
            count++;
        }

        /** Returns the encoded index block. */
        public byte[] finish() {
            ByteArrayBuilder out = new ByteArrayBuilder(entries.size() + 8);
            out.appendU32(count).append(entries.toByteArray());
            out.appendU32(out.crc32c());
            return out.toByteArray();
        }
    }

    /**
     * Decodes and verifies an index block.
     *
     * @throws CorruptionException if the checksum fails or the contents are malformed
     */
    public static IndexBlock decode(byte[] data) throws CorruptionException {
        if (data.length < 8) {
            throw new CorruptionException("index block of %d bytes is too short".formatted(data.length));
        }
        if (Coding.getU32(data, data.length - 4) != Crc.crc32c(data, 0, data.length - 4)) {
            throw new CorruptionException("index block checksum mismatch");
        }
        ByteBuffer in = ByteBuffer.wrap(data, 0, data.length - 4);
        long count = Integer.toUnsignedLong(in.getInt());
        if (count > in.remaining()) {
            throw new CorruptionException("index block claims %d entries".formatted(count));
        }
        byte[][] keys = new byte[(int) count][];
        long[] offsets = new long[(int) count];
        int[] sizes = new int[(int) count];
        for (int i = 0; i < count; i++) {
            int keyLength = VarInt.readInt(in);
            if (keyLength < 0 || keyLength + 12 > in.remaining()) {
                throw new CorruptionException("index entry %d runs past the end".formatted(i));
            }
            keys[i] = new byte[keyLength];
            in.get(keys[i]);
            offsets[i] = in.getLong();
            sizes[i] = in.getInt();
            if (i > 0 && Bytes.compare(keys[i - 1], keys[i]) >= 0) {
                throw new CorruptionException("index keys are not increasing at entry " + i);
            }
        }
        if (in.hasRemaining()) {
            throw new CorruptionException("%d trailing bytes in the index block".formatted(in.remaining()));
        }
        return new IndexBlock(keys, offsets, sizes);
    }

    /** Returns the first block whose last key is {@code >= key}, or {@link #count()} if there is none. */
    public int find(byte[] key) {
        int lo = 0;
        int hi = lastKeys.length;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (Bytes.compare(lastKeys[mid], key) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /** Returns the number of data blocks. */
    public int count() {
        return lastKeys.length;
    }

    /** Returns the last key of block {@code i}. */
    public byte[] lastKey(int i) {
        return lastKeys[i];
    }

    /** Returns the file offset of block {@code i}. */
    public long offset(int i) {
        return offsets[i];
    }

    /** Returns the size in bytes of block {@code i}. */
    public int size(int i) {
        return sizes[i];
    }
}
