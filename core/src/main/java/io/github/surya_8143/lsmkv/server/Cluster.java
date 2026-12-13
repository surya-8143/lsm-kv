package io.github.surya_8143.lsmkv.server;

import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

/**
 * What the server needs from a replicated cluster, in cluster mode: writes go through the cluster's
 * log, and reads wait until running them locally is linearizable. The server keeps everything about
 * connections and the order of replies.
 *
 * <p>The futures complete on other threads, and never exceptionally: a failure completes them with a
 * RESP error reply, such as {@code -NOTLEADER 127.0.0.1:6381}, for the server to send as it is.
 */
public interface Cluster {

    /**
     * Replicates a write command that {@link WriteCommands#check} accepted.
     *
     * @return completes with the command's reply once it is applied on this node, or with an error reply
     */
    CompletableFuture<byte[]> write(byte[][] args);

    /**
     * Asks for a read barrier.
     *
     * @return completes with null once a read run locally reflects every write acknowledged before this
     *     call, or with an error reply
     */
    CompletableFuture<byte[]> readBarrier();

    /** This node's role, for {@code INFO}: {@code leader}, {@code follower}, {@code candidate} or {@code pre_candidate}. */
    String role();

    /** Writes the fields of {@code INFO}'s cluster section, in order. */
    void info(BiConsumer<String, Object> field);
}
