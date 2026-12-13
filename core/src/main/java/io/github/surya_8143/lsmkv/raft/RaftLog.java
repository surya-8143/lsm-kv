package io.github.surya_8143.lsmkv.raft;

import java.util.ArrayList;
import java.util.List;

/**
 * A node's copy of the replicated log, in memory, plus what of it has reached storage.
 *
 * <p>Index 0 always holds {@link LogEntry#SENTINEL}, so every entry has a predecessor and the check "do
 * you hold (prevIndex, prevTerm)?" needs no special case for the start. Terms never decrease along the
 * log.
 *
 * <p>Entries after {@link #stableIndex()} are <em>unstable</em>: appended here but not yet persisted.
 * The core hands them to the runtime in a {@code Ready}, and the runtime reports back with
 * {@link #stableTo}. A follower may have to truncate entries that are already on disk (they conflicted
 * with the leader's); {@link #pendingTruncate()} then tells storage where to cut before appending the
 * unstable entries.
 *
 * <p>Not thread-safe: owned by one {@link RaftCore}.
 */
public final class RaftLog {

    private final ArrayList<LogEntry> entries = new ArrayList<>();
    private long stableIndex;
    private long pendingTruncate;

    /** An empty log: just the sentinel. */
    public RaftLog() {
        entries.add(LogEntry.SENTINEL);
    }

    /** A log holding {@code persisted} (indexes 1, 2, ...), all of it already in storage. */
    public static RaftLog restore(List<LogEntry> persisted) {
        RaftLog log = new RaftLog();
        for (LogEntry e : persisted) {
            log.append(e);
        }
        log.stableIndex = log.lastIndex();
        return log;
    }

    /** The index of the last entry; 0 if there are none besides the sentinel. */
    public long lastIndex() {
        return entries.size() - 1;
    }

    /** The term of the last entry. */
    public long lastTerm() {
        return entries.getLast().term();
    }

    /** The term of the entry at {@code index}, which must be in [0, {@link #lastIndex()}]. */
    public long term(long index) {
        return entry(index).term();
    }

    /** The entry at {@code index}, which must be in [0, {@link #lastIndex()}]. */
    public LogEntry entry(long index) {
        if (index < 0 || index > lastIndex()) {
            throw new IndexOutOfBoundsException("index %d outside [0, %d]".formatted(index, lastIndex()));
        }
        return entries.get((int) index);
    }

    /** Whether the log holds an entry at {@code index} with {@code term}. */
    public boolean matches(long index, long term) {
        return index >= 0 && index <= lastIndex() && term(index) == term;
    }

    /**
     * The entries from {@code from} on, as many as fit in {@code maxBytes} but always at least one if
     * there is any: an entry larger than the limit must still be replicated.
     *
     * @param from the first index, in [1, {@link #lastIndex()} + 1]
     */
    public List<LogEntry> slice(long from, long maxBytes) {
        if (from < 1 || from > lastIndex() + 1) {
            throw new IndexOutOfBoundsException("slice from %d outside [1, %d]".formatted(from, lastIndex() + 1));
        }
        List<LogEntry> out = new ArrayList<>();
        long bytes = 0;
        for (long i = from; i <= lastIndex(); i++) {
            LogEntry e = entry(i);
            bytes += e.sizeInBytes();
            if (!out.isEmpty() && bytes > maxBytes) {
                break;
            }
            out.add(e);
        }
        return out;
    }

    /** The entries in [{@code from}, {@code to}]; empty if {@code to < from}. */
    public List<LogEntry> entries(long from, long to) {
        if (to < from) {
            return List.of();
        }
        entry(from);
        entry(to);
        return List.copyOf(entries.subList((int) from, (int) to + 1));
    }

    /**
     * Appends {@code e}, which must be at {@link #lastIndex()} + 1 with a term no lower than
     * {@link #lastTerm()}.
     */
    public void append(LogEntry e) {
        if (e.index() != lastIndex() + 1) {
            throw new IllegalArgumentException("entry %s does not follow index %d".formatted(e, lastIndex()));
        }
        if (e.term() < lastTerm()) {
            throw new IllegalArgumentException("entry %s has a lower term than %d".formatted(e, lastTerm()));
        }
        entries.add(e);
    }

    /**
     * Removes every entry from {@code index} on. Past the end, this does nothing; the sentinel can't be
     * removed.
     *
     * @param index in [1, {@link #lastIndex()} + 1]
     */
    public void truncateFrom(long index) {
        if (index < 1) {
            throw new IllegalArgumentException("can't truncate from " + index + ": index 0 is the sentinel");
        }
        if (index > lastIndex() + 1) {
            throw new IndexOutOfBoundsException("truncate from %d past %d".formatted(index, lastIndex() + 1));
        }
        if (index <= stableIndex) {
            stableIndex = index - 1;
            pendingTruncate = pendingTruncate == 0 ? index : Math.min(pendingTruncate, index);
        }
        entries.subList((int) index, entries.size()).clear();
    }

    /** The last index known to be in storage. */
    public long stableIndex() {
        return stableIndex;
    }

    /** Where storage must truncate before appending {@link #unstableEntries()}; 0 if nowhere. */
    public long pendingTruncate() {
        return pendingTruncate;
    }

    /** The entries not yet in storage: after {@link #stableIndex()}. */
    public List<LogEntry> unstableEntries() {
        return entries(stableIndex + 1, lastIndex());
    }

    /** Records that storage now holds every entry up to {@code index}, and any pending truncation. */
    public void stableTo(long index) {
        if (index < stableIndex || index > lastIndex()) {
            throw new IllegalArgumentException("stableTo(%d) outside [%d, %d]".formatted(index, stableIndex, lastIndex()));
        }
        stableIndex = index;
        pendingTruncate = 0;
    }

    /**
     * Whether a candidate whose log ends at ({@code lastIndex}, {@code lastTerm}) is at least as up to
     * date as this log (Raft §5.4.1): a higher last term, or the same last term and at least as long.
     */
    public boolean isUpToDate(long lastTerm, long lastIndex) {
        return lastTerm > lastTerm() || (lastTerm == lastTerm() && lastIndex >= lastIndex());
    }

    /** The first index of the run of entries that share the term of the entry at {@code index}. */
    public long firstIndexOfTermAt(long index) {
        long term = term(index);
        long i = index;
        while (i > 1 && term(i - 1) == term) {
            i--;
        }
        return i;
    }

    /** The last index holding an entry of {@code term}, or 0 if the log has none. */
    public long lastIndexOfTerm(long term) {
        // Terms never decrease, so binary-search for the last entry with a term <= term.
        long lo = 0;
        long hi = lastIndex();
        while (lo < hi) {
            long mid = (lo + hi + 1) >>> 1;
            if (term(mid) <= term) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        return lo > 0 && term(lo) == term ? lo : 0;
    }
}
