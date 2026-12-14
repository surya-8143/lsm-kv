package io.github.surya_8143.lsmkv.cluster;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.raft.RaftCore;
import io.github.surya_8143.lsmkv.raft.RaftServer;
import io.github.surya_8143.lsmkv.server.ServerConfig;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import redis.clients.jedis.Jedis;

/**
 * A cluster of {@link ClusterNode}s in this JVM on loopback ports the OS picks. Each node is bound
 * first, so every port is known before any node starts; a stopped node restarts on its old ports.
 */
final class TestCluster implements AutoCloseable {

    static final String HOST = "127.0.0.1";

    /**
     * The nodes' Raft tick: elections after 0.4-0.8 s instead of the default 0.1-0.2 s. Each node
     * fsyncs a real Raft log, and on a slow disk (GitHub's Windows runners) one fsync can stall a node
     * long enough to start an election a test didn't ask for.
     */
    static final Duration TICK = Duration.ofMillis(40);

    private final Path dir;
    private final Duration requestTimeout;
    private final List<ClusterNode> nodes = new ArrayList<>();
    private final List<ClusterConfig.Member> members = new ArrayList<>();

    private TestCluster(Path dir, Duration requestTimeout) {
        this.dir = dir;
        this.requestTimeout = requestTimeout;
    }

    static TestCluster start(Path dir, int size, Duration requestTimeout) throws IOException {
        TestCluster c = new TestCluster(dir, requestTimeout);
        try {
            for (int id = 1; id <= size; id++) {
                ClusterNode node = ClusterNode.open(id, config(dir, id, 0),
                        new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), requestTimeout, TICK);
                c.nodes.add(node);
                c.members.add(new ClusterConfig.Member(id, HOST, node.raftAddress().getPort(), node.clientPort()));
            }
            for (ClusterNode node : c.nodes) {
                node.start(c.members);
            }
        } catch (IOException | RuntimeException e) {
            c.close();
            throw e;
        }
        return c;
    }

    private static ServerConfig config(Path dir, int id, int port) {
        return ServerConfig.defaults(dir.resolve("n" + id)).withPort(port);
    }

    int size() {
        return members.size();
    }

    List<ClusterConfig.Member> members() {
        return members;
    }

    /** The running node with {@code id}; fails if it is stopped. */
    ClusterNode node(int id) {
        return Objects.requireNonNull(nodes.get(id - 1), "node " + id + " is stopped");
    }

    boolean isRunning(int id) {
        return nodes.get(id - 1) != null;
    }

    List<ClusterNode> running() {
        return nodes.stream().filter(Objects::nonNull).toList();
    }

    int clientPort(int id) {
        return members.get(id - 1).clientPort();
    }

    Jedis jedis(int id) {
        return new Jedis(HOST, clientPort(id), 10_000);
    }

    /** Stops a node, as a crash would from the others' point of view. */
    void stop(int id) throws IOException {
        ClusterNode n = nodes.set(id - 1, null);
        if (n != null) {
            n.close();
        }
    }

    /** Starts a stopped node again from its directory, on its old ports. */
    void restart(int id) throws IOException {
        if (isRunning(id)) {
            throw new IllegalStateException("node " + id + " is running");
        }
        ClusterConfig.Member m = members.get(id - 1);
        ClusterNode n = ClusterNode.open(id, config(dir, id, m.clientPort()),
                new InetSocketAddress(InetAddress.getLoopbackAddress(), m.raftPort()), requestTimeout, TICK);
        try {
            n.start(members);
        } catch (IOException | RuntimeException e) {
            n.close();
            throw e;
        }
        nodes.set(id - 1, n);
    }

    /** Waits until one running node leads and every other running node agrees; returns its id. */
    int awaitLeader(Duration within) {
        int[] found = new int[1];
        await(() -> {
            List<ClusterNode> live = running();
            for (ClusterNode n : live) {
                RaftServer.Status s = n.status();
                if (s.role() == RaftCore.Role.LEADER && live.stream().allMatch(o -> o.status().leader() == n.id()
                        && o.status().term() == s.term())) {
                    found[0] = n.id();
                    return true;
                }
            }
            return false;
        }, within, "a leader every running node agrees on");
        return found[0];
    }

    /** Waits until every running node has applied everything up to {@code index}. */
    void awaitApplied(long index, Duration within) {
        await(() -> running().stream().allMatch(n -> n.status().applied() >= index), within,
                "every node to apply index " + index);
    }

    /** A node's user keys and values (the reserved keys starting with a zero byte left out). */
    static TreeMap<String, String> contents(ClusterNode n) {
        TreeMap<String, String> out = new TreeMap<>();
        try (KvIterator it = n.store().scan(new byte[] {1}, null)) {
            while (it.hasNext()) {
                KvEntry e = it.next();
                out.put(new String(e.key(), ISO_8859_1), new String(e.value(), ISO_8859_1));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out;
    }

    static void await(BooleanSupplier condition, Duration within, String what) {
        long deadline = System.nanoTime() + within.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out after " + within + " waiting for " + what);
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        for (int i = 0; i < nodes.size(); i++) {
            ClusterNode n = nodes.set(i, null);
            if (n == null) {
                continue;
            }
            try {
                n.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
