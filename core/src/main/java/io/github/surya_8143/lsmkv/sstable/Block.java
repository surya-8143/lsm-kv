package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.Crc;

/**
 * A parsed, checksum-verified data block (format in {@link BlockBuilder}). Immutable and safe to
 * share between threads; each reader gets its own {@link BlockIterator}.
 *
 * <p>The constructor verifies the CRC over the whole block and the restart array's bounds, so an
 * iterator only ever decodes bytes that are exactly what was written. A damaged block is rejected
 * before any entry is returned.
 */
public final class Block {

    private static final int TRAILER_BYTES = 8;

    private final byte[] data;
    private final int restartsStart;
    private final int numRestarts;

    /**
     * Parses {@code data}, which the block now owns.
     *
     * @throws CorruptionException if the checksum, the restart count or a restart offset is invalid
     */
    public Block(byte[] data) throws CorruptionException {
        if (data.length < TRAILER_BYTES + 4) {
            throw new CorruptionException("block of %d bytes is too short".formatted(data.length));
        }
        int stored = Coding.getU32(data, data.length - 4);
        if (stored != Crc.crc32c(data, 0, data.length - 4)) {
            throw new CorruptionException("block checksum mismatch");
        }
        long count = Integer.toUnsignedLong(Coding.getU32(data, data.length - TRAILER_BYTES));
        long maxCount = (data.length - TRAILER_BYTES) / 4;
        if (count < 1 || count > maxCount) {
            throw new CorruptionException("block has an invalid restart count " + count);
        }
        this.data = data;
        this.numRestarts = (int) count;
        this.restartsStart = data.length - TRAILER_BYTES - 4 * numRestarts;
        int previous = -1;
        for (int i = 0; i < numRestarts; i++) {
            int offset = restartOffset(i);
            if (offset < 0 || offset > restartsStart || offset <= previous && i > 0) {
                throw new CorruptionException("block restart %d has an invalid offset %d".formatted(i, offset));
            }
            previous = offset;
        }
    }

    /** Returns an unpositioned cursor over the block's entries. */
    public BlockIterator iterator() {
        return new BlockIterator(this);
    }

    /** Returns the block's size in bytes, trailer included. */
    public int size() {
        return data.length;
    }

    byte[] data() {
        return data;
    }

    /** Offset where the entries end and the restart array begins. */
    int entriesEnd() {
        return restartsStart;
    }

    int numRestarts() {
        return numRestarts;
    }

    int restartOffset(int index) {
        return Coding.getU32(data, restartsStart + 4 * index);
    }
}
