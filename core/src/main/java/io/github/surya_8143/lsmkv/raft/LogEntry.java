package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.Arrays;
import java.util.Objects;

/**
 * One entry of the replicated log: a command, and the position and leader term it was written at.
 *
 * <p>An empty command is the <em>no-op</em> a new leader appends at the start of its term (Raft §8): it
 * lets the leader commit entries from earlier terms, which it may not do by counting replicas alone.
 * Commands from clients are never empty. Index 0 holds a sentinel with term 0, so every real entry has
 * a predecessor; real entries have index ≥ 1 and term ≥ 1.
 *
 * <p>The array is not copied. Whoever creates an entry hands over ownership of {@code command}.
 *
 * @param index the entry's position in the log, from 1
 * @param term the term of the leader that created it
 * @param command the opaque command for the state machine; empty for a no-op
 */
public record LogEntry(long index, long term, byte[] command) {

    /** The entry at index 0 that every log starts with. */
    public static final LogEntry SENTINEL = new LogEntry(0, 0, Bytes.EMPTY);

    /** What {@link #sizeInBytes()} adds to each command for the index and term. */
    public static final int HEADER_BYTES = 16;

    /** Validates the components. */
    public LogEntry {
        Objects.requireNonNull(command, "command");
        if (index < 0 || term < 0) {
            throw new IllegalArgumentException("negative index or term: (%d, %d)".formatted(index, term));
        }
        if ((index == 0) != (term == 0)) {
            throw new IllegalArgumentException("only the sentinel at index 0 has term 0: (%d, %d)".formatted(index, term));
        }
    }

    /** The no-op a new leader appends at {@code index} in its {@code term}. */
    public static LogEntry noop(long index, long term) {
        return new LogEntry(index, term, Bytes.EMPTY);
    }

    /** Whether this is a leader's no-op rather than a client command. */
    public boolean isNoop() {
        return command.length == 0;
    }

    /** The size used to limit how much one message carries: the command plus {@link #HEADER_BYTES}. */
    public long sizeInBytes() {
        return (long) command.length + HEADER_BYTES;
    }

    /** Compares by contents, not by array identity. */
    @Override
    public boolean equals(Object other) {
        return other instanceof LogEntry e && index == e.index && term == e.term && Arrays.equals(command, e.command);
    }

    @Override
    public int hashCode() {
        return Objects.hash(index, term) * 31 + Arrays.hashCode(command);
    }

    @Override
    public String toString() {
        return "(" + index + "," + term + (isNoop() ? ",noop)" : "," + Bytes.describe(command) + ")");
    }
}
