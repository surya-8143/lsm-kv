package io.github.surya_8143.lsmkv.server;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Counters about the server itself (the store keeps its own in {@link io.github.surya_8143.lsmkv.Stats}),
 * reported by {@code INFO}. Updated by the event loop thread; readable from any thread.
 */
public final class ServerStats {

    private final long startNanos = System.nanoTime();
    private final AtomicLong connectionsReceived = new AtomicLong();
    private final AtomicLong connectedClients = new AtomicLong();
    private final AtomicLong commandsProcessed = new AtomicLong();
    private final AtomicLong protocolErrors = new AtomicLong();
    private final AtomicLong clientsClosedForOutput = new AtomicLong();
    private final AtomicLong walSyncRounds = new AtomicLong();

    /** Creates zeroed counters; uptime starts now. */
    public ServerStats() {}

    /** Seconds since these counters were created. */
    public long uptimeSeconds() {
        return (System.nanoTime() - startNanos) / 1_000_000_000L;
    }

    /** Connections accepted since start. */
    public long connectionsReceived() {
        return connectionsReceived.get();
    }

    /** Connections currently open. */
    public long connectedClients() {
        return connectedClients.get();
    }

    /** Commands executed, including those that replied with an error. */
    public long commandsProcessed() {
        return commandsProcessed.get();
    }

    /** Connections closed because they sent malformed RESP. */
    public long protocolErrors() {
        return protocolErrors.get();
    }

    /** Connections closed because their unread replies passed the hard output limit. */
    public long clientsClosedForOutput() {
        return clientsClosedForOutput.get();
    }

    /** Event-loop rounds that ended with one fsync covering every write in the round ({@code always} mode). */
    public long walSyncRounds() {
        return walSyncRounds.get();
    }

    void connectionOpened() {
        connectionsReceived.incrementAndGet();
        connectedClients.incrementAndGet();
    }

    void connectionClosed() {
        connectedClients.decrementAndGet();
    }

    void commandProcessed() {
        commandsProcessed.incrementAndGet();
    }

    void protocolError() {
        protocolErrors.incrementAndGet();
    }

    void closedForOutput() {
        clientsClosedForOutput.incrementAndGet();
    }

    void walSyncRound() {
        walSyncRounds.incrementAndGet();
    }
}
