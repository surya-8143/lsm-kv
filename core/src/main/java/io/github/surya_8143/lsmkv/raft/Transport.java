package io.github.surya_8143.lsmkv.raft;

import java.io.Closeable;
import java.io.IOException;
import java.util.function.Consumer;

/**
 * Carries {@link RaftMessage}s between the nodes of a cluster. Delivery is best effort: messages may
 * be lost, delayed, duplicated or reordered, all of which Raft tolerates. What the transport must not
 * do is block the Raft thread.
 */
public interface Transport extends Closeable {

    /**
     * Starts receiving. {@code receiver} gets every message addressed to this node, from the
     * transport's own threads.
     */
    void start(Consumer<RaftMessage> receiver) throws IOException;

    /** Queues {@code message} for {@code message.to()}, or drops it; never blocks. */
    void send(RaftMessage message);

    /** Stops sending and receiving. */
    @Override
    void close() throws IOException;
}
