package io.github.surya_8143.lsmkv.raft;

import java.io.Serial;

/** Thrown when a client request reaches a node that isn't the leader. */
public final class NotLeaderException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final int leaderHint;

    /** @param leaderHint the leader this node knows of, or {@link RaftCore#NONE} */
    public NotLeaderException(int leaderHint) {
        super(leaderHint == RaftCore.NONE ? "not the leader; no leader known" : "not the leader; try node " + leaderHint);
        this.leaderHint = leaderHint;
    }

    /** The leader this node knows of, or {@link RaftCore#NONE}. */
    public int leaderHint() {
        return leaderHint;
    }
}
