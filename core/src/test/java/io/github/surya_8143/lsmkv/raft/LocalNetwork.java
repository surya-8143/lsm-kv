package io.github.surya_8143.lsmkv.raft;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * An in-memory network for {@link RaftServer}s in one JVM. Sending hands the message straight to the
 * receiver's queue; a node can be cut off, which drops everything it sends or should receive.
 */
final class LocalNetwork {

    private final ConcurrentHashMap<Integer, Consumer<RaftMessage>> receivers = new ConcurrentHashMap<>();
    private final Set<Integer> isolated = ConcurrentHashMap.newKeySet();

    Transport transport(int id) {
        return new Transport() {
            @Override
            public void start(Consumer<RaftMessage> receiver) {
                receivers.put(id, receiver);
            }

            @Override
            public void send(RaftMessage message) {
                if (message.from() != id) {
                    throw new AssertionError("node " + id + " sent a message from " + message.from());
                }
                if (isolated.contains(message.from()) || isolated.contains(message.to())) {
                    return;
                }
                Consumer<RaftMessage> receiver = receivers.get(message.to());
                if (receiver != null) {
                    receiver.accept(message);
                }
            }

            @Override
            public void close() {
                receivers.remove(id);
            }
        };
    }

    void isolate(int id) {
        isolated.add(id);
    }

    void heal() {
        isolated.clear();
    }
}
