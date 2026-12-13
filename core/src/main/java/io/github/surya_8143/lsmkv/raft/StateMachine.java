package io.github.surya_8143.lsmkv.raft;

import java.io.IOException;

/**
 * What a {@link RaftServer} applies committed entries to. Implementations remember how far they got
 * themselves, durably and atomically with each entry's effects, so after a restart the server resumes
 * from {@link #lastApplied()} and no entry is applied twice.
 */
public interface StateMachine {

    /** The index of the last entry applied, 0 if none. */
    long lastApplied();

    /**
     * Applies the entry after {@link #lastApplied()}.
     *
     * @return the reply for the client that proposed it, or null (always for a no-op)
     * @throws IOException if it can't; the server then stops, since it can't skip the entry
     */
    byte[] apply(LogEntry entry) throws IOException;
}
