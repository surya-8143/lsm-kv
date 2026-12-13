package io.github.surya_8143.lsmkv.raft;

/**
 * A confirmed read point from {@link RaftCore#readIndex(long)}: once the state machine has applied up
 * to {@code index}, reading from it is linearizable, that is, it reflects every write acknowledged
 * before the read was requested.
 *
 * @param ctx the id the caller gave the request
 * @param index the leader's commit index when the request arrived
 */
public record ReadState(long ctx, long index) {}
