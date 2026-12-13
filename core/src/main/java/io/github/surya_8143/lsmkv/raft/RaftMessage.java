package io.github.surya_8143.lsmkv.raft;

import java.util.List;

/**
 * The messages Raft nodes exchange: the paper's two RPCs and their replies, as one-way messages.
 *
 * <p>Every message carries the sender's current term. A node that sees a higher term than its own
 * adopts it and becomes a follower; a request with a lower term is rejected with the current term, so
 * the stale sender learns it is behind.
 */
public sealed interface RaftMessage {

    /** The sender's term (for a pre-vote request, the term it would campaign in). */
    long term();

    /** The sending node's id. */
    int from();

    /** The receiving node's id. */
    int to();

    /**
     * A candidate asks for a vote (Raft §5.2). With {@code preVote}, it only asks whether it
     * <em>would</em> get the vote, without anyone changing term (Raft thesis §9.6): {@code term} is then
     * the candidate's term + 1, and its own term stays unchanged.
     *
     * @param lastIndex the index of the candidate's last log entry
     * @param lastTerm the term of the candidate's last log entry
     */
    record RequestVote(long term, int from, int to, long lastIndex, long lastTerm, boolean preVote)
            implements RaftMessage {}

    /**
     * The answer to a {@link RequestVote}. A granted pre-vote carries the term the candidate asked about;
     * any rejection carries the voter's own term.
     */
    record RequestVoteResp(long term, int from, int to, boolean granted, boolean preVote) implements RaftMessage {}

    /**
     * The leader replicates entries (Raft §5.3), or sends none as a heartbeat. The follower accepts only
     * if its log holds an entry at {@code prevIndex} with {@code prevTerm}.
     *
     * @param entries the entries after {@code prevIndex}, possibly none
     * @param commit the leader's commit index
     * @param readCtx a pending {@code readIndex} request the follower's reply confirms, or 0
     */
    record AppendEntries(long term, int from, int to, long prevIndex, long prevTerm, List<LogEntry> entries, long commit,
            long readCtx) implements RaftMessage {

        /** Copies {@code entries}. */
        public AppendEntries {
            entries = List.copyOf(entries);
        }
    }

    /**
     * The answer to an {@link AppendEntries}.
     *
     * @param success whether the follower's log matched at {@code prevIndex}
     * @param matchIndex on success, the last index the follower now shares with the leader
     *     ({@code prevIndex} + the number of entries)
     * @param rejectedIndex on rejection, the {@code prevIndex} that didn't match, so the leader can tell
     *     a fresh rejection from one that a later success already overtook
     * @param conflictIndex on rejection, where the leader should try next: the follower's last index + 1
     *     if its log is too short, else the first index of {@code conflictTerm}
     * @param conflictTerm on rejection, the term of the follower's entry at {@code prevIndex}, or 0 if it
     *     has none there
     * @param readCtx the request's {@code readCtx}, echoed
     */
    record AppendEntriesResp(long term, int from, int to, boolean success, long matchIndex, long rejectedIndex,
            long conflictIndex, long conflictTerm, long readCtx) implements RaftMessage {}
}
