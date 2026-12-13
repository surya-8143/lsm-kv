package io.github.surya_8143.lsmkv.raft;

/**
 * The part of a node's state that must survive a crash, besides the log (Raft's Figure 2 "persistent
 * state", plus the commit index).
 *
 * <p>{@code term} and {@code votedFor} must be on disk before the node answers a vote, or a restarted
 * node could vote twice in one term. {@code commit} is persisted so a restarted node can re-apply its
 * committed entries without waiting for a leader; it is safe to lose (the leader would tell it again),
 * but never to overstate.
 *
 * @param term the latest term this node has seen
 * @param votedFor the node it voted for in {@code term}, or {@link #NO_VOTE}
 * @param commit the highest log index known to be committed
 */
public record HardState(long term, int votedFor, long commit) {

    /** {@code votedFor} when the node hasn't voted in its current term. */
    public static final int NO_VOTE = -1;

    /** The state of a node that has never run. */
    public static final HardState EMPTY = new HardState(0, NO_VOTE, 0);

    /** Validates the components. */
    public HardState {
        if (term < 0 || commit < 0 || votedFor < NO_VOTE) {
            throw new IllegalArgumentException("invalid hard state: term %d, votedFor %d, commit %d"
                    .formatted(term, votedFor, commit));
        }
    }
}
