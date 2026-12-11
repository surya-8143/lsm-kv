package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.util.VarInt;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * A cursor over one {@link Block}.
 *
 * <p>{@link #seek} binary-searches the restart points (whose keys are stored in full) for the last
 * one whose key is below the target, then decodes forward to the first key at or above it, so a seek
 * costs {@code O(log restarts + restartInterval)} key comparisons. Every key is rebuilt into a fresh
 * array, so returned keys stay valid after the cursor moves. Not thread-safe.
 */
public final class BlockIterator implements InternalIterator {

    private final Block block;
    private final ByteBuffer in;
    private int nextOffset;
    private byte[] key = Bytes.EMPTY;
    private Value value;
    private boolean valid;

    BlockIterator(Block block) {
        this.block = block;
        this.in = ByteBuffer.wrap(block.data(), 0, block.entriesEnd());
    }

    @Override
    public boolean isValid() {
        return valid;
    }

    @Override
    public void seekToFirst() throws CorruptionException {
        seekToRestart(0);
        parseNext();
    }

    @Override
    public void seek(byte[] target) throws CorruptionException {
        int lo = 0;
        int hi = block.numRestarts() - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (Bytes.compare(restartKey(mid), target) < 0) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        seekToRestart(lo);
        parseNext();
        while (valid && Bytes.compare(key, target) < 0) {
            parseNext();
        }
    }

    @Override
    public void next() throws CorruptionException {
        checkValid();
        parseNext();
    }

    @Override
    public byte[] key() {
        checkValid();
        return key;
    }

    @Override
    public Value value() {
        checkValid();
        return value;
    }

    /** Nothing to release: the block is in memory. */
    @Override
    public void close() {}

    private void seekToRestart(int index) {
        nextOffset = block.restartOffset(index);
        key = Bytes.EMPTY;
        valid = false;
    }

    /** Decodes the full key stored at restart point {@code index}. */
    private byte[] restartKey(int index) throws CorruptionException {
        in.position(block.restartOffset(index));
        int shared = VarInt.readInt(in);
        int unshared = VarInt.readInt(in);
        VarInt.readInt(in);
        if (shared != 0) {
            throw new CorruptionException("restart point %d shares a prefix".formatted(index));
        }
        checkLength(unshared, 1);
        in.get();
        byte[] full = new byte[unshared];
        in.get(full);
        return full;
    }

    private void parseNext() throws CorruptionException {
        if (nextOffset >= block.entriesEnd()) {
            valid = false;
            return;
        }
        in.position(nextOffset);
        int shared = VarInt.readInt(in);
        int unshared = VarInt.readInt(in);
        int valueLength = VarInt.readInt(in);
        if (shared < 0 || shared > key.length) {
            throw new CorruptionException("entry shares %d bytes of a %d-byte key".formatted(shared, key.length));
        }
        if (unshared < 0 || valueLength < 0 || (long) unshared + valueLength + 1 > in.remaining()) {
            throw new CorruptionException("entry lengths run past the end of the block");
        }
        int type = in.get();
        byte[] next = Arrays.copyOf(key, shared + unshared);
        in.get(next, shared, unshared);
        Value nextValue = switch (type) {
            case 0 -> {
                byte[] bytes = new byte[valueLength];
                in.get(bytes);
                yield Value.put(bytes);
            }
            case 1 -> {
                if (valueLength != 0) {
                    throw new CorruptionException("tombstone with a %d-byte value".formatted(valueLength));
                }
                yield Value.TOMBSTONE;
            }
            default -> throw new CorruptionException("unknown entry type " + type);
        };
        key = next;
        value = nextValue;
        nextOffset = in.position();
        valid = true;
    }

    private void checkLength(int length, int extra) throws CorruptionException {
        if (length < 0 || (long) length + extra > in.remaining()) {
            throw new CorruptionException("entry lengths run past the end of the block");
        }
    }

    private void checkValid() {
        if (!valid) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
    }
}
