package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.util.VarInt;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * An ordered list of puts and deletes that {@link KvStore#write} applies atomically.
 *
 * <p>The batch copies the arrays it is given, so callers may reuse theirs immediately. Operations
 * are replayed in insertion order, so a later operation on the same key wins. Not thread-safe.
 *
 * <p>A batch is also the unit written to the write-ahead log, so a crash leaves either all of its
 * operations or none. Encoding ({@link #encode()}):
 * <pre>
 *   | count u32 | op × count |
 *   op = | type u8 (1 PUT, 2 DEL) | keyLen varint | key | (PUT only: valLen varint | value) |
 * </pre>
 * {@link #approximateSize()} is exactly the encoded size.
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

    private static final byte TYPE_PUT = 1;
    private static final byte TYPE_DELETE = 2;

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

    /**
     * Appends every operation of {@code other} after this batch's own. Group commit uses this to merge
     * the batches of several writers into one log record. {@code other} is unchanged.
     */
    public WriteBatch append(WriteBatch other) {
        ops.addAll(other.ops);
        approximateSize += other.approximateSize - HEADER_BYTES;
        return this;
    }

    /** Returns the on-disk encoding, exactly {@link #approximateSize()} bytes long. */
    public byte[] encode() {
        if (approximateSize > Integer.MAX_VALUE) {
            throw new IllegalStateException("batch of %d bytes is too large to encode".formatted(approximateSize));
        }
        ByteBuffer out = ByteBuffer.allocate((int) approximateSize);
        out.putInt(ops.size());
        for (Op op : ops) {
            switch (op) {
                case Put(byte[] key, byte[] value) -> {
                    out.put(TYPE_PUT);
                    VarInt.writeInt(out, key.length);
                    out.put(key);
                    VarInt.writeInt(out, value.length);
                    out.put(value);
                }
                case Delete(byte[] key) -> {
                    out.put(TYPE_DELETE);
                    VarInt.writeInt(out, key.length);
                    out.put(key);
                }
            }
        }
        return out.array();
    }

    /**
     * Decodes {@link #encode()}'s output. Every byte must be accounted for.
     *
     * @throws CorruptionException if the input is truncated, has trailing bytes, an unknown operation
     *     type or a length that points past the end
     */
    public static WriteBatch decode(byte[] encoded) throws CorruptionException {
        ByteBuffer in = ByteBuffer.wrap(encoded);
        if (in.remaining() < HEADER_BYTES) {
            throw new CorruptionException("write batch of %d bytes is shorter than its header".formatted(encoded.length));
        }
        long count = Integer.toUnsignedLong(in.getInt());
        WriteBatch batch = new WriteBatch();
        for (long i = 0; i < count; i++) {
            if (!in.hasRemaining()) {
                throw new CorruptionException("write batch truncated: %d of %d operations".formatted(i, count));
            }
            byte type = in.get();
            byte[] key = readBytes(in);
            switch (type) {
                case TYPE_PUT -> batch.addOwned(new Put(key, readBytes(in)));
                case TYPE_DELETE -> batch.addOwned(new Delete(key));
                default -> throw new CorruptionException("unknown write batch operation type " + type);
            }
        }
        if (in.hasRemaining()) {
            throw new CorruptionException("%d trailing bytes after the write batch".formatted(in.remaining()));
        }
        return batch;
    }

    private static byte[] readBytes(ByteBuffer in) throws CorruptionException {
        long length = Integer.toUnsignedLong(VarInt.readInt(in));
        if (length > in.remaining()) {
            throw new CorruptionException("length %d points past the end of the write batch".formatted(length));
        }
        byte[] bytes = new byte[(int) length];
        in.get(bytes);
        return bytes;
    }

    /** Adds an operation whose arrays nobody else references, skipping the defensive copy. */
    private void addOwned(Op op) {
        ops.add(op);
        approximateSize += switch (op) {
            case Put(byte[] key, byte[] value) ->
                    1 + VarInt.intSize(key.length) + key.length + VarInt.intSize(value.length) + value.length;
            case Delete(byte[] key) -> 1 + VarInt.intSize(key.length) + key.length;
        };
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
