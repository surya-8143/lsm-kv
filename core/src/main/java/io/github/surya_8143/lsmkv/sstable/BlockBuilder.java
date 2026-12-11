package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.ByteArrayBuilder;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.Arrays;

/**
 * Builds one data block of an SSTable from entries added in strictly increasing key order.
 *
 * <pre>
 *   | entry × n | restartOffset u32 × r | r u32 | crc32c u32 |
 *   entry = | shared varint | unshared varint | valueLen varint | type u8 | key suffix | value |
 *   type  = 0 PUT, 1 TOMBSTONE
 * </pre>
 *
 * <p><strong>Prefix compression.</strong> Sorted neighbours share long prefixes ({@code user:1041:name},
 * {@code user:1041:email}, ...), so each entry stores only the length of the prefix it shares with the
 * previous key plus the differing suffix. To keep lookups fast, every {@code restartInterval}-th entry
 * is a <em>restart point</em> stored with the full key ({@code shared = 0}), and the block ends with the
 * offsets of all restart points. A reader binary-searches the restart points by full key, then decodes
 * forward at most {@code restartInterval} entries. Interval 1 means no compression and pure binary
 * search; 16 (LevelDB's default) trades a short linear scan for a smaller block.
 *
 * <p>The checksum covers every byte before it. Not thread-safe.
 */
public final class BlockBuilder {

    private final int restartInterval;
    private final ByteArrayBuilder buffer = new ByteArrayBuilder(4096);
    private int[] restarts = new int[16];
    private int restartCount;
    private int counter;
    private byte[] lastKey;
    private int entries;
    private boolean finished;

    /** Creates a builder that stores a full key every {@code restartInterval} entries. */
    public BlockBuilder(int restartInterval) {
        if (restartInterval < 1) {
            throw new IllegalArgumentException("restartInterval must be >= 1, got " + restartInterval);
        }
        this.restartInterval = restartInterval;
        reset();
    }

    /** Discards everything and starts an empty block. */
    public void reset() {
        buffer.reset();
        restartCount = 0;
        addRestart(0);
        counter = 0;
        lastKey = Bytes.EMPTY;
        entries = 0;
        finished = false;
    }

    /**
     * Appends an entry.
     *
     * @throws IllegalArgumentException if {@code key} is not greater than the previous key
     */
    public void add(byte[] key, Value value) {
        if (finished) {
            throw new IllegalStateException("block already finished");
        }
        if (entries > 0 && Bytes.compare(key, lastKey) <= 0) {
            throw new IllegalArgumentException("keys must strictly increase: %s after %s"
                    .formatted(Bytes.describe(key), Bytes.describe(lastKey)));
        }
        int shared = 0;
        if (counter < restartInterval) {
            // The index of the first differing byte, which is the shared prefix length; -1 only when
            // both keys are equal, which strict ordering allows just for a first, empty key.
            int mismatch = Arrays.mismatch(lastKey, key);
            shared = mismatch < 0 ? key.length : mismatch;
        } else {
            addRestart(buffer.size());
            counter = 0;
        }
        byte[] valueBytes = value.bytes();
        buffer.appendVarInt(shared)
                .appendVarInt(key.length - shared)
                .appendVarInt(valueBytes.length)
                .appendU8(value.tombstone() ? 1 : 0)
                .append(key, shared, key.length - shared)
                .append(valueBytes);
        lastKey = key;
        counter++;
        entries++;
    }

    /** Returns the size {@link #finish()} would produce now. */
    public int estimatedSize() {
        return buffer.size() + restartCount * 4 + 4 + 4;
    }

    /** Appends the restart array, its count and the checksum, and returns the finished block. */
    public byte[] finish() {
        for (int i = 0; i < restartCount; i++) {
            buffer.appendU32(restarts[i]);
        }
        buffer.appendU32(restartCount);
        buffer.appendU32(buffer.crc32c());
        finished = true;
        return buffer.toByteArray();
    }

    /** Returns whether no entries have been added. */
    public boolean isEmpty() {
        return entries == 0;
    }

    /** Returns the number of entries added. */
    public int entries() {
        return entries;
    }

    /** Returns the last key added. */
    public byte[] lastKey() {
        return lastKey;
    }

    private void addRestart(int offset) {
        if (restartCount == restarts.length) {
            restarts = Arrays.copyOf(restarts, restarts.length * 2);
        }
        restarts[restartCount++] = offset;
    }
}
