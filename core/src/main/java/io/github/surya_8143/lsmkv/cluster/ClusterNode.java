package io.github.surya_8143.lsmkv.cluster;

import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.raft.CommandCodec;
import io.github.surya_8143.lsmkv.raft.FileRaftStorage;
import io.github.surya_8143.lsmkv.raft.KvStateMachine;
import io.github.surya_8143.lsmkv.raft.NotLeaderException;
import io.github.surya_8143.lsmkv.raft.RaftCore;
import io.github.surya_8143.lsmkv.raft.RaftServer;
import io.github.surya_8143.lsmkv.raft.TcpTransport;
import io.github.surya_8143.lsmkv.server.Cluster;
import io.github.surya_8143.lsmkv.server.EventLoopServer;
import io.github.surya_8143.lsmkv.server.ServerConfig;
import io.github.surya_8143.lsmkv.server.WriteCommands;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;

/**
 * One node of a replicated LSM-KV cluster: its store, its Raft log in {@code <dir>/raft/}, a
 * {@link RaftServer} applying the log to the store, the {@link TcpTransport} to the other nodes, and
 * the Redis-protocol server for clients.
 *
 * <p>The store runs without syncing its own write-ahead log: the Raft log, synced before anything is
 * acknowledged, is what makes a write durable, and the store's applied index tells a restarted node
 * where to resume (see {@link KvStateMachine}). One fsync per batch of writes, not two.
 *
 * <p>Starting takes two steps, {@link #open} then {@link #start}, so a test can bind every node's
 * ports (port 0 picks free ones) before telling the nodes about each other. {@link #start(ClusterConfig,
 * ServerConfig)} does both.
 */
public final class ClusterNode implements Closeable {

    /** How long a client request waits for the cluster before it gets a {@code -TIMEOUT} reply. */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(5);

    private static final System.Logger LOG = System.getLogger(ClusterNode.class.getName());

    private final int id;
    private final LsmStore store;
    private final FileRaftStorage storage;
    private final KvStateMachine stateMachine;
    private final TcpTransport transport;
    private final long timeoutMillis;
    private final EventLoopServer server;
    private final Duration tick;
    private volatile RaftServer raft;
    private volatile Map<Integer, String> clientAddresses = Map.of();
    private boolean started;
    private boolean closed;

    private ClusterNode(int id, LsmStore store, FileRaftStorage storage, TcpTransport transport,
            ServerConfig serverConfig, Duration requestTimeout, Duration tick) throws IOException {
        this.id = id;
        this.tick = tick;
        this.store = store;
        this.storage = storage;
        this.transport = transport;
        this.timeoutMillis = requestTimeout.toMillis();
        this.stateMachine = new KvStateMachine(store);
        this.server = EventLoopServer.bindCluster(store, serverConfig, new Adapter());
    }

    /**
     * Opens node {@code id}'s store and Raft log in {@code serverConfig.dir()} and binds its client
     * port ({@code serverConfig}) and Raft port, without serving yet.
     */
    public static ClusterNode open(int id, ServerConfig serverConfig, InetSocketAddress raftAddress,
            Duration requestTimeout) throws IOException {
        return open(id, serverConfig, raftAddress, requestTimeout, RaftServer.DEFAULT_TICK);
    }

    /**
     * As {@link #open(int, ServerConfig, InetSocketAddress, Duration)}, with Raft ticking every
     * {@code tick}: elections time out after 10-20 ticks and the leader sends heartbeats every 2. The
     * default, 10 ms, fails over fast on a local SSD; a disk whose fsync can stall for longer than the
     * election timeout needs a longer tick, or a stalled node will cause needless elections.
     */
    public static ClusterNode open(int id, ServerConfig serverConfig, InetSocketAddress raftAddress,
            Duration requestTimeout, Duration tick) throws IOException {
        if (requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new IllegalArgumentException("requestTimeout must be positive");
        }
        if (tick.isNegative() || tick.isZero()) {
            throw new IllegalArgumentException("tick must be positive");
        }
        Options options = serverConfig.storeOptions().toBuilder().syncPolicy(SyncPolicy.NONE).build();
        LsmStore store = LsmStore.open(serverConfig.dir(), options);
        FileRaftStorage storage = null;
        TcpTransport transport = null;
        try {
            storage = FileRaftStorage.open(options.env(), serverConfig.dir().resolve("raft"));
            transport = TcpTransport.bind(id, raftAddress);
            return new ClusterNode(id, store, storage, transport, serverConfig, requestTimeout, tick);
        } catch (IOException | RuntimeException e) {
            TcpTransport t = transport;
            FileRaftStorage st = storage;
            closeAll(e, t == null ? null : t::close, st == null ? null : st::close, store::close);
            throw e;
        }
    }

    /** Opens node {@code cluster.id()} where {@code cluster} says, and starts it. */
    public static ClusterNode start(ClusterConfig cluster, ServerConfig serverConfig) throws IOException {
        return start(cluster, serverConfig, RaftServer.DEFAULT_TICK);
    }

    /** As {@link #start(ClusterConfig, ServerConfig)}, with Raft ticking every {@code tick}. */
    public static ClusterNode start(ClusterConfig cluster, ServerConfig serverConfig, Duration tick)
            throws IOException {
        ClusterConfig.Member self = cluster.self();
        ServerConfig own = serverConfig.withPort(self.clientPort());
        ClusterNode node = open(cluster.id(), own, new InetSocketAddress(own.bind(), self.raftPort()),
                DEFAULT_REQUEST_TIMEOUT, tick);
        try {
            node.start(cluster.members());
        } catch (IOException | RuntimeException e) {
            node.close();
            throw e;
        }
        return node;
    }

    /** Meets the other members, starts Raft and starts serving clients. Once. */
    public synchronized void start(List<ClusterConfig.Member> members) throws IOException {
        if (started || closed) {
            throw new IllegalStateException(started ? "already started" : "closed");
        }
        Map<Integer, String> addresses = new HashMap<>();
        for (ClusterConfig.Member m : members) {
            addresses.put(m.id(), m.clientAddress());
            if (m.id() != id) {
                transport.addPeer(m.id(), m.raftAddress());
            }
        }
        if (!addresses.containsKey(id)) {
            throw new IllegalArgumentException("node " + id + " is not among the members " + addresses.keySet());
        }
        clientAddresses = Map.copyOf(addresses);
        RaftServer r = new RaftServer(RaftCore.Config.of(id, List.copyOf(addresses.keySet())), storage, stateMachine,
                transport, tick);
        r.start();
        raft = r;
        started = true;
        server.serve();
        LOG.log(System.Logger.Level.INFO, "Cluster node {0} started; members {1}", id, addresses);
    }

    /** This node's id. */
    public int id() {
        return id;
    }

    /** The client port actually bound. */
    public int clientPort() {
        return server.port();
    }

    /** The Raft address actually bound. */
    public InetSocketAddress raftAddress() {
        return transport.localAddress();
    }

    /** Raft's view of this node, or null before {@link #start}. */
    public RaftServer.Status status() {
        RaftServer r = raft;
        return r == null ? null : r.status();
    }

    /**
     * Blocks until the node stops by itself: its client server or its Raft thread failed. A node
     * that can't persist or apply its log must not linger half-alive, so the process should exit.
     */
    public void awaitTermination() throws InterruptedException {
        while (server.isRunning()) {
            RaftServer r = raft;
            if (r != null && !r.status().running()) {
                return;
            }
            Thread.sleep(100);
        }
    }

    /** What stopped the node by itself, or null. */
    public Throwable failure() {
        RaftServer r = raft;
        Throwable f = r == null ? null : r.failure();
        return f != null ? f : server.failure();
    }

    /** The node's replica, for inspection; only the Raft log writes to it. */
    public LsmStore store() {
        return store;
    }

    /** Stops serving, stops Raft, then closes the transport, the Raft log and the store. Idempotent. */
    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        server.stop();
        RaftServer r = raft;
        if (r != null) {
            r.close();
        }
        IOException failure = closeAll(null, transport::close, storage::close, store::close);
        if (failure != null) {
            throw failure;
        }
    }

    /** Something to close; null entries are skipped. */
    private interface Closer {
        void close() throws IOException;
    }

    private static IOException closeAll(Exception primary, Closer... resources) {
        IOException failure = null;
        for (Closer c : resources) {
            if (c == null) {
                continue;
            }
            try {
                c.close();
            } catch (IOException e) {
                if (primary != null) {
                    primary.addSuppressed(e);
                } else if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        return failure;
    }

    /** What the client server sees of the cluster. Errors become replies the client can act on. */
    private final class Adapter implements Cluster {

        @Override
        public CompletableFuture<byte[]> write(byte[][] args) {
            RaftServer r = raft;
            if (r == null) {
                return CompletableFuture.completedFuture(WriteCommands.error("ERR the cluster node isn't started"));
            }
            CompletableFuture<byte[]> applied;
            try {
                applied = r.propose(CommandCodec.encode(args));
            } catch (IllegalArgumentException e) {
                return CompletableFuture.completedFuture(WriteCommands.error("ERR " + e.getMessage()));
            }
            return applied.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .handle((reply, e) -> e == null ? reply : errorReply(e, true));
        }

        @Override
        public CompletableFuture<byte[]> readBarrier() {
            RaftServer r = raft;
            if (r == null) {
                return CompletableFuture.completedFuture(WriteCommands.error("ERR the cluster node isn't started"));
            }
            return r.readIndex().orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .handle((ok, e) -> e == null ? null : errorReply(e, false));
        }

        @Override
        public String role() {
            RaftServer.Status s = status();
            return s == null ? "starting" : s.role().name().toLowerCase(Locale.ROOT);
        }

        @Override
        public void info(BiConsumer<String, Object> field) {
            RaftServer.Status s = status();
            field.accept("node_id", id);
            field.accept("role", role());
            if (s == null) {
                return;
            }
            field.accept("raft_running", s.running() ? 1 : 0);
            field.accept("term", s.term());
            field.accept("leader_id", s.leader() == RaftCore.NONE ? "none" : s.leader());
            field.accept("leader", leaderAddress(s.leader()));
            field.accept("commit_index", s.commit());
            field.accept("last_applied", s.applied());
            field.accept("last_log_index", s.lastIndex());
            field.accept("raft_log_syncs", s.logSaves());
            field.accept("raft_messages_dropped", transport.dropped());
            field.accept("members", clientAddresses.size());
        }

        private byte[] errorReply(Throwable e, boolean write) {
            Throwable cause = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
            return switch (cause) {
                case NotLeaderException nl -> WriteCommands.error("NOTLEADER " + leaderAddress(nl.leaderHint()));
                case TimeoutException _ -> WriteCommands.error("TIMEOUT the cluster didn't answer within %d ms%s"
                        .formatted(timeoutMillis, write ? "; the write may still take effect" : ""));
                case RejectedExecutionException r -> WriteCommands.error("ERR busy: " + r.getMessage());
                default -> WriteCommands.error("ERR cluster node unavailable: " + cause.getMessage());
            };
        }

        private String leaderAddress(int leader) {
            return Objects.requireNonNullElse(clientAddresses.get(leader), "unknown");
        }
    }
}
