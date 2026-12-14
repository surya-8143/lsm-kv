package io.github.surya_8143.lsmkv.raft;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(120)
class RaftServerTest {

    private static final Options KV_OPTIONS = Options.forTesting().toBuilder().syncPolicy(SyncPolicy.NONE).build();

    /**
     * The nodes' tick: elections after 0.4-0.8 s. Each node fsyncs a real Raft log, and on a slow disk
     * (GitHub's Windows runners) one fsync can stall a node past the default 100-200 ms, which starts
     * an election the test didn't ask for.
     */
    private static final Duration TICK = Duration.ofMillis(40);

    @TempDir
    Path dir;

    private final LocalNetwork network = new LocalNetwork();
    private final List<Node> nodes = new ArrayList<>();

    @AfterEach
    void stopAll() throws IOException {
        for (Node n : nodes) {
            n.stop();
        }
    }

    // ---------------------------------------------------------------- single node

    @Test
    void aSingleNodeLeadsAndAppliesItsProposals() throws Exception {
        Node n = start(1, List.of(1));
        awaitLeader(List.of(n));
        assertThat(text(n.server.propose(command("SET", "a", "1")).get(10, SECONDS))).isEqualTo("+OK\r\n");
        assertThat(text(n.server.propose(command("DEL", "a", "zz")).get(10, SECONDS))).isEqualTo(":1\r\n");
        assertThat(text(n.server.propose(command("SET", "b", "2")).get(10, SECONDS))).isEqualTo("+OK\r\n");
        n.server.readIndex().get(10, SECONDS);
        assertThat(contents(n)).isEqualTo(Map.of("b", "2"));
        RaftServer.Status s = n.server.status();
        assertThat(s.id()).isEqualTo(1);
        assertThat(s.leader()).isEqualTo(1);
        assertThat(s.lastIndex()).as("the no-op and three commands").isEqualTo(4);
        await(() -> n.server.status().applied() == 4, "the status shows everything applied");
        assertThat(n.server.status().commit()).isEqualTo(4);
        assertThatThrownBy(() -> n.server.propose(new byte[0])).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void proposalsThatArriveTogetherShareOneLogSync() throws Exception {
        Node n = new Node(1, List.of(1));
        n.slowSaves = true;
        n.start();
        awaitLeader(List.of(n));
        n.server.propose(command("SET", "warm", "up")).get(10, SECONDS);
        long savesBefore = n.saves;
        List<CompletableFuture<byte[]>> futures = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            futures.add(n.server.propose(command("SET", "k" + i, "v" + i)));
        }
        for (CompletableFuture<byte[]> f : futures) {
            assertThat(text(f.get(10, SECONDS))).isEqualTo("+OK\r\n");
        }
        assertThat(n.saves - savesBefore).as("log syncs for 300 proposals made while the disk was busy")
                .isPositive().isLessThan(30);
        assertThat(contents(n)).hasSize(301);
    }

    @Test
    void aRestartResumesFromTheStoreWithoutReapplying() throws Exception {
        Node n = start(1, List.of(1));
        awaitLeader(List.of(n));
        for (int i = 0; i < 50; i++) {
            n.server.propose(command("SET", "k" + i, "v" + i)).get(10, SECONDS);
        }
        long applied = n.sm.lastApplied();
        assertThat(applied).isEqualTo(51);
        n.stop();

        n.openStores();
        assertThat(n.sm.lastApplied()).isEqualTo(51);
        n.createServer();
        assertThat(n.storage.hardState().commit()).as("the lazily saved commit index is raised to what was applied")
                .isGreaterThanOrEqualTo(51);
        n.server.start();
        awaitLeader(List.of(n));
        n.server.propose(command("SET", "after", "restart")).get(10, SECONDS);
        assertThat(n.applies).as("only the new term's no-op and the new command are applied").isEqualTo(2);
        assertThat(contents(n)).hasSize(51).containsEntry("after", "restart");
    }

    @Test
    void entriesTheStateMachineLostAreAppliedAgainFromTheLog() throws Exception {
        Path raftDir = dir.resolve("lost").resolve("raft");
        ListStateMachine first = new ListStateMachine(0);
        try (FileRaftStorage storage = FileRaftStorage.open(NioEnv.INSTANCE, raftDir);
             RaftServer server = new RaftServer(RaftCore.Config.of(1, List.of(1)), storage, first,
                     network.transport(1), RaftServer.DEFAULT_TICK)) {
            server.start();
            for (int i = 0; i < 10; i++) {
                proposeWhenLeader(server, command("SET", "k" + i, "v")).get(10, SECONDS);
            }
        }
        assertThat(first.applied).hasSize(11);

        // As if the store lost every write it hadn't synced: it reports nothing applied.
        ListStateMachine second = new ListStateMachine(0);
        try (FileRaftStorage storage = FileRaftStorage.open(NioEnv.INSTANCE, raftDir);
             RaftServer server = new RaftServer(RaftCore.Config.of(1, List.of(1)), storage, second,
                     network.transport(1), RaftServer.DEFAULT_TICK)) {
            server.start();
            await(() -> second.lastApplied() >= 12, "the log re-applied after the new term's no-op commits");
        }
        assertThat(second.applied.subList(0, 11)).as("the same entries, in order").isEqualTo(first.applied);
        assertThat(second.applied.get(11).isNoop()).isTrue();
    }

    @Test
    void theLargestCommandFitsInTheLogAndOneByteMoreIsRefused() throws Exception {
        Path raftDir = dir.resolve("big").resolve("raft");
        ListStateMachine sm = new ListStateMachine(0);
        try (FileRaftStorage storage = FileRaftStorage.open(NioEnv.INSTANCE, raftDir);
             RaftServer server = new RaftServer(RaftCore.Config.of(1, List.of(1)), storage, sm,
                     network.transport(1), RaftServer.DEFAULT_TICK)) {
            server.start();
            assertThatThrownBy(() -> server.propose(new byte[RaftServer.MAX_COMMAND_BYTES + 1]))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("the limit is");
            proposeWhenLeader(server, new byte[RaftServer.MAX_COMMAND_BYTES]).get(30, SECONDS);
            assertThat(server.status().running()).isTrue();
        }
        try (FileRaftStorage storage = FileRaftStorage.open(NioEnv.INSTANCE, raftDir)) {
            assertThat(storage.entries().getLast().command()).hasSize(RaftServer.MAX_COMMAND_BYTES);
        }
    }

    @Test
    void aStateMachineAheadOfTheLogIsRefused() throws IOException {
        try (FileRaftStorage storage = FileRaftStorage.open(NioEnv.INSTANCE, dir.resolve("raft"))) {
            assertThatThrownBy(() -> new RaftServer(RaftCore.Config.of(1, List.of(1)), storage, new ListStateMachine(5),
                    network.transport(1), RaftServer.DEFAULT_TICK))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("applied 5 entries");
        }
    }

    @Test
    void aStorageFailureStopsTheNodeAndFailsEveryRequest() throws Exception {
        Node n = start(1, List.of(1));
        awaitLeader(List.of(n));
        n.server.propose(command("SET", "a", "1")).get(10, SECONDS);
        n.failSaves = true;
        CompletableFuture<byte[]> failed = n.server.propose(command("SET", "b", "2"));
        assertThatThrownBy(() -> failed.get(10, SECONDS)).isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(IllegalStateException.class).hasRootCauseMessage("disk on fire");
        await(() -> !n.server.status().running(), "the status shows it stopped");
        assertThat(n.server.failure()).isInstanceOf(UncheckedIOException.class);
        assertThat(n.server.propose(command("SET", "c", "3"))).isCompletedExceptionally();
        assertThat(n.server.readIndex()).isCompletedExceptionally();
    }

    // ---------------------------------------------------------------- three nodes

    @Test
    void threeNodesReplicateAndFollowersRedirect() throws Exception {
        List<Node> cluster = startCluster(3);
        Node leader = awaitLeader(cluster);
        List<CompletableFuture<byte[]>> futures = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            futures.add(leader.server.propose(command("SET", "k" + i % 50, "v" + i)));
        }
        for (CompletableFuture<byte[]> f : futures) {
            assertThat(text(f.get(10, SECONDS))).isEqualTo("+OK\r\n");
        }
        long last = leader.server.status().lastIndex();
        await(() -> cluster.stream().allMatch(n -> n.sm.lastApplied() == last), "every node applies everything");
        for (Node n : cluster) {
            assertThat(contents(n)).as("node %d", n.id).isEqualTo(contents(leader)).hasSize(50);
        }
        for (Node follower : cluster) {
            if (follower != leader) {
                assertNotLeader(follower.server.propose(command("SET", "x", "1")), leader.id);
                assertNotLeader(follower.server.readIndex(), leader.id);
            }
        }
    }

    /**
     * Leadership may move during the test (Raft doesn't promise it won't), so each request goes to
     * whichever node leads at the time, and a write acknowledged by one leader must be seen by a read
     * on the next.
     */
    @Test
    void aReadOnTheLeaderSeesEveryAcknowledgedWrite() throws Exception {
        List<Node> cluster = startCluster(3);
        for (int i = 0; i < 100; i++) {
            byte[] write = command("SET", "counter", Integer.toString(i));
            onTheLeader(cluster, leader -> leader.server.propose(write).get(10, SECONDS));
            Node served = onTheLeader(cluster, leader -> {
                leader.server.readIndex().get(10, SECONDS);
                return leader;
            });
            assertThat(new String(served.store.get("counter".getBytes(ISO_8859_1)), ISO_8859_1))
                    .as("read %d on node %d", i, served.id).isEqualTo(Integer.toString(i));
        }
    }

    private interface LeaderCall<T> {
        T call(Node leader) throws Exception;
    }

    /** Runs {@code call} on the current leader, again on the next one if leadership moved meanwhile. */
    private static <T> T onTheLeader(List<Node> cluster, LeaderCall<T> call) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try {
                return call.call(awaitLeader(cluster));
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof NotLeaderException) || attempt == 10) {
                    throw e;
                }
            }
        }
    }

    @Test
    void aCutOffLeaderIsReplacedAndItsUncommittedWriteFails() throws Exception {
        List<Node> cluster = startCluster(3);
        Node old = awaitLeader(cluster);
        old.server.propose(command("SET", "before", "1")).get(10, SECONDS);
        long oldTerm = old.server.status().term();

        network.isolate(old.id);
        CompletableFuture<byte[]> lost = old.server.propose(command("SET", "lost", "x"));
        CompletableFuture<Void> read = old.server.readIndex();
        List<Node> rest = cluster.stream().filter(n -> n != old).toList();
        Node next = awaitLeader(rest);
        assertThat(next.server.status().term()).isGreaterThan(oldTerm);
        assertThat(text(next.server.propose(command("SET", "after", "2")).get(10, SECONDS))).isEqualTo("+OK\r\n");
        assertNotLeader(read, RaftCore.NONE);
        assertThat(lost).as("still waiting: it may yet be committed, as far as the old leader knows").isNotDone();

        network.heal();
        assertThatThrownBy(() -> lost.get(10, SECONDS)).cause().isInstanceOf(NotLeaderException.class);
        long last = next.server.status().lastIndex();
        await(() -> cluster.stream().allMatch(n -> n.sm.lastApplied() >= last), "the old leader catches up");
        for (Node n : cluster) {
            assertThat(contents(n)).as("node %d", n.id).isEqualTo(Map.of("before", "1", "after", "2"));
        }
    }

    @Test
    void closingFailsTheRequestsStillWaiting() throws Exception {
        List<Node> cluster = startCluster(3);
        Node leader = awaitLeader(cluster);
        network.isolate(leader.id);
        CompletableFuture<byte[]> waiting = leader.server.propose(command("SET", "a", "1"));
        leader.server.close();
        assertThatThrownBy(() -> waiting.get(10, SECONDS)).cause().isInstanceOf(IllegalStateException.class)
                .hasMessage("raft node stopped");
        assertThat(leader.server.propose(command("SET", "b", "1"))).isCompletedExceptionally();
        assertThat(leader.server.status().running()).isFalse();
    }

    // ---------------------------------------------------------------- helpers

    /** A node: an LSM store and a Raft log in its own directory, wired to the shared network. */
    private final class Node {
        final int id;
        final List<Integer> voters;
        LsmStore store;
        FileRaftStorage storage;
        KvStateMachine sm;
        RaftServer server;
        Transport transport;
        volatile boolean slowSaves;
        volatile boolean failSaves;
        volatile long saves;
        volatile int applies;

        Node(int id, List<Integer> voters) {
            this.id = id;
            this.voters = voters;
            nodes.add(this);
        }

        void start() throws IOException {
            openStores();
            createServer();
            server.start();
        }

        void openStores() throws IOException {
            store = LsmStore.open(dir.resolve("n" + id).resolve("kv"), KV_OPTIONS);
            storage = FileRaftStorage.open(NioEnv.INSTANCE, dir.resolve("n" + id).resolve("raft"));
            sm = new KvStateMachine(store);
            applies = 0;
        }

        void createServer() {
            RaftStorage wrapped = new RaftStorage() {
                @Override
                public HardState hardState() {
                    return storage.hardState();
                }

                @Override
                public List<LogEntry> entries() {
                    return storage.entries();
                }

                @Override
                public void save(HardState hs, long truncateFrom, List<LogEntry> entries) {
                    if (failSaves) {
                        throw new UncheckedIOException(new IOException("disk on fire"));
                    }
                    if (slowSaves) {
                        try {
                            Thread.sleep(2);
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                    storage.save(hs, truncateFrom, entries);
                    saves++;
                }
            };
            StateMachine counted = new StateMachine() {
                @Override
                public long lastApplied() {
                    return sm.lastApplied();
                }

                @Override
                public byte[] apply(LogEntry entry) throws IOException {
                    applies++;
                    return sm.apply(entry);
                }
            };
            transport = network.transport(id);
            server = new RaftServer(RaftCore.Config.of(id, voters), wrapped, counted, transport, TICK);
        }

        void stop() throws IOException {
            if (server == null) {
                return;
            }
            server.close();
            transport.close();
            storage.close();
            store.close();
            server = null;
        }
    }

    /** A state machine that just records what it applies. */
    private static final class ListStateMachine implements StateMachine {
        final List<LogEntry> applied = new ArrayList<>();
        volatile long last;

        ListStateMachine(long last) {
            this.last = last;
        }

        @Override
        public long lastApplied() {
            return last;
        }

        @Override
        public byte[] apply(LogEntry entry) {
            if (entry.index() != last + 1) {
                throw new IllegalStateException("entry " + entry.index() + " after " + last);
            }
            applied.add(entry);
            last = entry.index();
            return entry.isNoop() ? null : "+OK\r\n".getBytes(ISO_8859_1);
        }
    }

    private Node start(int id, List<Integer> voters) throws IOException {
        Node n = new Node(id, voters);
        n.start();
        return n;
    }

    private List<Node> startCluster(int size) throws IOException {
        List<Integer> voters = new ArrayList<>();
        for (int id = 1; id <= size; id++) {
            voters.add(id);
        }
        List<Node> cluster = new ArrayList<>();
        for (int id : voters) {
            cluster.add(start(id, voters));
        }
        return cluster;
    }

    /** Waits until one of {@code candidates} leads, as the other candidates agree. */
    private static Node awaitLeader(List<Node> candidates) {
        Node[] found = new Node[1];
        await(() -> {
            for (Node n : candidates) {
                RaftServer.Status s = n.server.status();
                if (s.role() == RaftCore.Role.LEADER && candidates.stream()
                        .allMatch(o -> o.server.status().leader() == n.id && o.server.status().term() == s.term())) {
                    found[0] = n;
                    return true;
                }
            }
            return false;
        }, "a leader among " + candidates.stream().map(c -> c.id).toList());
        return found[0];
    }

    private static CompletableFuture<byte[]> proposeWhenLeader(RaftServer server, byte[] command) {
        await(() -> server.status().role() == RaftCore.Role.LEADER, "leadership");
        return server.propose(command);
    }

    private static void await(BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    private static void assertNotLeader(CompletableFuture<?> future, int hint) {
        assertThatThrownBy(() -> future.get(10, SECONDS)).isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(NotLeaderException.class)
                .satisfies(e -> {
                    if (hint != RaftCore.NONE) {
                        assertThat(((NotLeaderException) e).leaderHint()).isEqualTo(hint);
                    }
                });
    }

    private static byte[] command(String... args) {
        byte[][] out = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            out[i] = args[i].getBytes(ISO_8859_1);
        }
        return CommandCodec.encode(out);
    }

    private static String text(byte[] reply) {
        return reply == null ? null : new String(reply, ISO_8859_1);
    }

    private static Map<String, String> contents(Node n) throws IOException {
        Map<String, String> out = new LinkedHashMap<>();
        try (KvIterator it = n.store.scan(new byte[] {1}, null)) {
            while (it.hasNext()) {
                KvEntry e = it.next();
                out.put(new String(e.key(), ISO_8859_1), new String(e.value(), ISO_8859_1));
            }
        }
        return out;
    }
}
