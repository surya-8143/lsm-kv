package io.github.surya_8143.lsmkv.raft;

import java.util.List;

/**
 * Where a node keeps its {@link HardState} and log so they survive a crash.
 *
 * <p>The core reads storage once, when it starts. After that the runtime writes what each
 * {@code Ready} asks for with {@link #save}, which must be durable when it returns: the runtime sends
 * the Ready's messages next, and a vote or an acknowledgement must never be sent for state that a
 * crash could still lose.
 */
public interface RaftStorage {

    /** The last saved hard state, or {@link HardState#EMPTY}. */
    HardState hardState();

    /** Every saved entry, at indexes 1, 2, ... (not the sentinel). */
    List<LogEntry> entries();

    /**
     * Durably applies, in this order: removes every entry from {@code truncateFrom} on (if it is not 0),
     * appends {@code entries}, then records {@code hardState} (if it is not null). The order matters for a
     * crash part-way: a hard state's commit index must never point past the saved log.
     *
     * @param hardState the new hard state, or null if it hasn't changed
     * @param truncateFrom the first index to remove, or 0 for none
     * @param entries the entries to append after the (possibly truncated) end of the log
     */
    void save(HardState hardState, long truncateFrom, List<LogEntry> entries);
}
