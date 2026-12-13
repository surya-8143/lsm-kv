package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.server.WriteCommands;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Applies committed Raft log entries to a {@link KvStore}: the replicated key-value store.
 *
 * <p>Each entry becomes one atomic {@link WriteBatch} holding its effects and the entry's index,
 * under {@link #APPLIED_KEY}. So the store always holds exactly the effects of entries
 * {@code 1..lastApplied()}, even when it runs without syncing its write-ahead log and a power loss
 * drops its newest writes: the index is lost along with the effects, and the node applies those
 * entries again from its Raft log, which is durable. No entry is applied twice or skipped.
 *
 * <p>Applying is deterministic. Every node runs the same entries in the same order on the same
 * contents, so every node reaches the same state and makes the same reply. A command that can't run
 * (it was malformed, or the store refuses a key or value) still counts as applied, with an error
 * reply and no effects, so that no node gets stuck on it. That needs the nodes to share their
 * {@link io.github.surya_8143.lsmkv.Options} limits on key and value sizes.
 *
 * <p>Not thread-safe: one thread applies, in log order. {@link #lastApplied()} may be read from any
 * thread.
 */
public final class KvStateMachine implements StateMachine {

    /** Where the index of the last applied entry is kept, as 8 big-endian bytes. Clients can't write
     *  keys starting with a zero byte in cluster mode, so this can't collide with theirs. */
    public static final byte[] APPLIED_KEY = "\0raft/applied".getBytes(StandardCharsets.US_ASCII);

    private final KvStore store;
    private volatile long lastApplied;

    /**
     * Wraps a store, reading how far it has applied.
     *
     * @throws CorruptionException if the stored index is damaged
     */
    public KvStateMachine(KvStore store) throws IOException {
        this.store = Objects.requireNonNull(store, "store");
        byte[] stored = store.get(APPLIED_KEY);
        if (stored == null) {
            lastApplied = 0;
        } else if (stored.length != Long.BYTES || ByteBuffer.wrap(stored).getLong() < 0) {
            throw new CorruptionException("the applied index under \\0raft/applied is damaged: %d bytes"
                    .formatted(stored.length));
        } else {
            lastApplied = ByteBuffer.wrap(stored).getLong();
        }
    }

    /** The index of the last entry applied, 0 if none. */
    @Override
    public long lastApplied() {
        return lastApplied;
    }

    /**
     * Applies the entry after {@link #lastApplied()}.
     *
     * @return the command's RESP-encoded reply, or null for a leader's no-op
     * @throws IllegalStateException if {@code entry} isn't the next one
     * @throws IOException if the store can't write; the entry isn't applied, and the store has failed
     */
    @Override
    public byte[] apply(LogEntry entry) throws IOException {
        if (entry.index() != lastApplied + 1) {
            throw new IllegalStateException("entry %d applied after entry %d".formatted(entry.index(), lastApplied));
        }
        byte[] index = ByteBuffer.allocate(Long.BYTES).putLong(entry.index()).array();
        byte[] reply = null;
        try {
            WriteBatch batch = new WriteBatch();
            if (!entry.isNoop()) {
                WriteCommands.Effect effect = run(entry.command());
                batch = effect.batch();
                reply = effect.reply();
            }
            batch.put(APPLIED_KEY, index);
            store.write(batch);
        } catch (IllegalArgumentException e) {
            // The store refused a key or value: write nothing of the command, but move past it.
            WriteBatch onlyIndex = new WriteBatch();
            onlyIndex.put(APPLIED_KEY, index);
            store.write(onlyIndex);
            reply = WriteCommands.error("ERR " + e.getMessage());
        }
        lastApplied = entry.index();
        return reply;
    }

    /** Decodes and runs a command; a command that can't run gets an error reply and no effects. */
    private WriteCommands.Effect run(byte[] command) throws IOException {
        byte[][] args;
        try {
            args = CommandCodec.decode(command);
        } catch (CorruptionException e) {
            return new WriteCommands.Effect(new WriteBatch(),
                    WriteCommands.error("ERR malformed command in the raft log: " + e.getMessage()));
        }
        String error = WriteCommands.check(args, true);
        if (error != null) {
            return new WriteCommands.Effect(new WriteBatch(), WriteCommands.error(error));
        }
        return WriteCommands.run(store, args);
    }
}
