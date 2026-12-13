package io.github.surya_8143.lsmkv.raft;

import java.util.ArrayList;
import java.util.List;

/**
 * {@link RaftStorage} in memory, for tests and the simulator: "durable" means it outlives the
 * {@link RaftCore} that wrote it, which is how the simulator models a crash and restart.
 *
 * <p>Every save is checked: entries must continue the log without gaps or overlaps, and the commit
 * index must stay within it. A rejected save changes nothing, so a bug in the core shows up as an
 * exception rather than as a quietly corrupted log.
 */
public final class MemoryRaftStorage implements RaftStorage {

    private final ArrayList<LogEntry> entries = new ArrayList<>();
    private HardState hardState = HardState.EMPTY;
    private long saves;

    @Override
    public synchronized HardState hardState() {
        return hardState;
    }

    @Override
    public synchronized List<LogEntry> entries() {
        return List.copyOf(entries);
    }

    /** The index of the last saved entry, 0 if none. */
    public synchronized long lastIndex() {
        return entries.size();
    }

    /** How many times {@link #save} has succeeded. */
    public synchronized long saves() {
        return saves;
    }

    @Override
    public synchronized void save(HardState newState, long truncateFrom, List<LogEntry> newEntries) {
        long end = entries.size();
        if (truncateFrom != 0) {
            if (truncateFrom < 1 || truncateFrom > end + 1) {
                throw new IllegalArgumentException("truncate from %d outside [1, %d]".formatted(truncateFrom, end + 1));
            }
            end = truncateFrom - 1;
        }
        long previousTerm = end == 0 ? 0 : entries.get((int) end - 1).term();
        for (LogEntry e : newEntries) {
            if (e.index() != end + 1 || e.term() < previousTerm) {
                throw new IllegalArgumentException("entry %s does not continue the log at index %d, term %d"
                        .formatted(e, end, previousTerm));
            }
            end++;
            previousTerm = e.term();
        }
        long commit = (newState != null ? newState : hardState).commit();
        if (commit > end) {
            throw new IllegalArgumentException("commit %d is past the log's end %d".formatted(commit, end));
        }
        if (truncateFrom != 0) {
            entries.subList((int) truncateFrom - 1, entries.size()).clear();
        }
        entries.addAll(newEntries);
        if (newState != null) {
            hardState = newState;
        }
        saves++;
    }
}
