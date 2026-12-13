package io.github.surya_8143.lsmkv.raft;

import java.util.List;

/**
 * Everything a {@link RaftCore} wants done, collected since the previous Ready. Handle it in order:
 * persist ({@code truncateFrom}, {@code entries}, {@code hardState}), then send {@code messages}, then
 * apply {@code committedEntries} and answer {@code readStates}; then call {@link RaftCore#advance}.
 *
 * @param hardState the hard state to persist, or null if unchanged
 * @param truncateFrom where storage must cut its log before appending {@code entries}, or 0
 * @param entries log entries to persist
 * @param messages messages to send, only after persisting
 * @param committedEntries entries to apply to the state machine, in order, only after persisting
 * @param readStates confirmed read points
 */
public record Ready(HardState hardState, long truncateFrom, List<LogEntry> entries, List<RaftMessage> messages,
        List<LogEntry> committedEntries, List<ReadState> readStates) {

    /** Copies the lists. */
    public Ready {
        entries = List.copyOf(entries);
        messages = List.copyOf(messages);
        committedEntries = List.copyOf(committedEntries);
        readStates = List.copyOf(readStates);
    }

    /** Whether there is nothing to do. */
    public boolean isEmpty() {
        return hardState == null && truncateFrom == 0 && entries.isEmpty() && messages.isEmpty()
                && committedEntries.isEmpty() && readStates.isEmpty();
    }
}
