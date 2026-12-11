package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.util.VarInt;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * An ordered list of puts and deletes that {@link KvStore#write} applies atomically.
 *
 * <p>The batch copies the arrays it is given, so callers may reuse theirs immediately. Operations
 * are replayed in insertion order, so a later operation on the same key wins. Not thread-safe.
 *
 * <p>On disk (from Phase 2) a batch is {@code | count u32 | op × count |} with
 * {@code op = | type u8 (1 PUT, 2 DEL) | keyLen varint | key | (PUT only: valLen varint | value) |};
 * {@link #approximateSize()} is exactly that encoded size.
 */
public final class WriteBatch {

    /** Receives a batch's operations in order. Implementations must not modify the arrays. */
    public interface Handler {

        /** Called for each put. */
        void put(byte[] key, byte[] value);

        /** Called for each delete. */
        void delete(byte[] key);
    }

    private sealed interface Op permits Put, Delete {}

    private record Put(byte[] key, byte[] value) implements Op {}

    private record Delete(byte[] key) implements Op {}

    /** The size of the {@code count u32} header. */
    static final int HEADER_BYTES = 4;

    private final List<Op> ops = new ArrayList<>();
    private long approximateSize = HEADER_BYTES;

    /** Creates an empty batch. */
    public WriteBatch() {}

    /** Appends a put of copies of {@code key} and {@code value}. */
    public WriteBatch put(byte[] key, byte[] value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        ops.add(new Put(key.clone(), value.clone()));
        approximateSize += 1 + VarInt.intSize(key.length) + key.length + VarInt.intSize(value.length) + value.length;
        return this;
    }

    /** Appends a delete of a copy of {@code key}. */
    public WriteBatch delete(byte[] key) {
        Objects.requireNonNull(key, "key");
        ops.add(new Delete(key.clone()));
        approximateSize += 1 + VarInt.intSize(key.length) + key.length;
        return this;
    }

    /** Returns the number of operations. */
    public int count() {
        return ops.size();
    }

    /** Returns whether the batch holds no operations. */
    public boolean isEmpty() {
        return ops.isEmpty();
    }

    /** Returns the batch's encoded size in bytes, header included. */
    public long approximateSize() {
        return approximateSize;
    }

    /** Removes every operation so the batch can be reused. */
    public void clear() {
        ops.clear();
        approximateSize = HEADER_BYTES;
    }

    /** Replays the operations, in order, into {@code handler}. */
    public void forEach(Handler handler) {
        Objects.requireNonNull(handler, "handler");
        for (Op op : ops) {
            switch (op) {
                case Put(byte[] key, byte[] value) -> handler.put(key, value);
                case Delete(byte[] key) -> handler.delete(key);
            }
        }
    }

    @Override
    public String toString() {
        return "WriteBatch[count=" + ops.size() + ", approximateSize=" + approximateSize + "]";
    }
}
