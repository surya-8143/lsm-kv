/**
 * Cluster mode: a {@link io.github.surya_8143.lsmkv.cluster.ClusterNode} replicates a store over Raft
 * ({@link io.github.surya_8143.lsmkv.raft}) and serves it to Redis clients
 * ({@link io.github.surya_8143.lsmkv.server}). Writes go through the leader's log; reads on the leader
 * wait for a ReadIndex confirmation; followers answer {@code -NOTLEADER host:port}.
 */
package io.github.surya_8143.lsmkv.cluster;
