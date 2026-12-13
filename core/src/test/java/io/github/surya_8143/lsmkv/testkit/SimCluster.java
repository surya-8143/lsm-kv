package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.raft.LogEntry;
import io.github.surya_8143.lsmkv.raft.MemoryRaftStorage;
import io.github.surya_8143.lsmkv.raft.NotLeaderException;
import io.github.surya_8143.lsmkv.raft.RaftCore;
import io.github.surya_8143.lsmkv.raft.RaftCore.Role;
import io.github.surya_8143.lsmkv.raft.RaftMessage;
import io.github.surya_8143.lsmkv.raft.ReadState;
import io.github.surya_8143.lsmkv.raft.Ready;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.Predicate;
import java.util.stream.IntStream;

/**
 * A deterministic Raft cluster: 3 or 5 {@link RaftCore}s, each with {@link MemoryRaftStorage} and a list
 * of applied entries, joined by a {@link SimNetwork}. Everything random comes from one seed.
 *
 * <p>It runs in two ways. {@link #runRandom} takes seeded random steps, each one of: tick a node,
 * deliver messages, crash or restart a node, partition or heal the network, propose a command or
 * request a read at a leader. A delivery step delivers 1 to 8 due messages in random order: at one
 * message per step the network would carry about as much as the cluster sends, and its queues would
 * grow without bound (congestion that says nothing about Raft). Scenario tests instead drive it by hand ({@link #tick}, {@link #deliverAll},
 * {@link #crash}, ...).
 *
 * <p>After every step it handles each node's Ready as a runtime must (persist, then send, then apply)
 * and checks Raft's safety properties (Raft §5.4, Figure 3):
 * <ul>
 *   <li><b>Election Safety</b>: at most one leader per term.
 *   <li><b>Log Matching</b>: if two logs hold an entry with the same index and term, they are
 *       identical up to it.
 *   <li><b>Leader Completeness</b>: an entry committed in a term is in the log of every leader of a
 *       later term.
 *   <li><b>State Machine Safety</b>: the sequences nodes apply are prefixes of one another.
 *   <li>Linearizable reads: a read point covers every write acknowledged before the read was asked.
 * </ul>
 * A violation throws {@link AssertionError} naming the seed, the step and the recent events.
 */
public final class SimCluster {

    /** A proposal made at a leader, waiting to learn whether it took effect. */
    private record Proposal(int node, long index, long term, byte[] command) {}

    /** A read requested at a leader, and the latest acknowledged write it must cover. */
    private record ReadCheck(int node, long ctx, long mustCover) {}

    /** One simulated machine. Its storage survives a crash; the core and the applied list don't. */
    public static final class SimNode {
        private final int id;
        private final MemoryRaftStorage storage;
        private RaftCore core;
        private final List<LogEntry> applied = new ArrayList<>();
        private final Map<Long, Proposal> proposals = new HashMap<>();
        private final List<ReadState> readStates = new ArrayList<>();
        private long checkedCommit;
        private long verifiedTerm = -1;
        private long verifiedUpTo;

        private SimNode(int id, MemoryRaftStorage storage) {
            this.id = id;
            this.storage = storage;
        }

        /** The node's id. */
        public int id() {
            return id;
        }

        /** The running core; throws if the node is down. */
        public RaftCore core() {
            if (core == null) {
                throw new IllegalStateException("node " + id + " is down");
            }
            return core;
        }

        /** Whether the node is running. */
        public boolean isUp() {
            return core != null;
        }

        /** The node's storage. */
        public MemoryRaftStorage storage() {
            return storage;
        }

        /** What this node's state machine applied since it last started. */
        public List<LogEntry> applied() {
            return List.copyOf(applied);
        }

        /** The read states this node produced since it last started. */
        public List<ReadState> readStates() {
            return List.copyOf(readStates);
        }
    }

    private final long seed;
    private final SplittableRandom random;
    private final SimNetwork network;
    private final List<Integer> ids;
    private final SimNode[] nodes;
    private final boolean preVote;
    private final long maxMessageBytes;

    private final Map<Long, Integer> leaderOfTerm = new HashMap<>();
    private final List<LogEntry> committed = new ArrayList<>();
    private final List<Long> committedInTerm = new ArrayList<>();
    private final List<LogEntry> appliedSequence = new ArrayList<>();
    private final boolean[] logChanged;
    private final List<Proposal> acknowledged = new ArrayList<>();
    private long latestAcknowledged;
    private final List<ReadCheck> readChecks = new ArrayList<>();
    private long nextCtx = 1;
    private long nextCommand = 1;
    private double crashMidReadyRate;

    private final List<RaftMessage> delivered = new ArrayList<>();
    private final ArrayDeque<String> trace = new ArrayDeque<>();
    private long step;
    private long crashes;
    private long partitions;
    private int convergedAfter = -1;

    /** A cluster of nodes 1..size with empty storage. */
    public SimCluster(int size, long seed, boolean preVote, long maxMessageBytes) {
        this(seed, preVote, maxMessageBytes, IntStream.rangeClosed(1, size).mapToObj(i -> new MemoryRaftStorage()).toList());
    }

    /** A cluster of nodes 1..n starting from the given storage, node i from {@code storages.get(i - 1)}. */
    public SimCluster(long seed, boolean preVote, long maxMessageBytes, List<MemoryRaftStorage> storages) {
        this.seed = seed;
        this.random = new SplittableRandom(seed);
        this.network = new SimNetwork(random.split());
        this.preVote = preVote;
        this.maxMessageBytes = maxMessageBytes;
        this.ids = IntStream.rangeClosed(1, storages.size()).boxed().toList();
        this.nodes = new SimNode[storages.size()];
        this.logChanged = new boolean[storages.size()];
        Arrays.fill(logChanged, true);
        for (int id : ids) {
            nodes[id - 1] = new SimNode(id, storages.get(id - 1));
            start(nodes[id - 1]);
        }
        checkInvariants();
    }

    // ---------------------------------------------------------------- random runs

    /**
     * Runs {@code steps} random steps with faults: messages delayed up to 5 steps, 5% dropped, 2%
     * duplicated, delivered out of order; crashes, restarts, partitions and heals at
     * {@code faultRate} of the steps; and 1 in 500 Readies crash their node after persisting but before
     * sending (the contract allows that moment).
     */
    public void runRandom(int steps, double faultRate) {
        network.setFaults(true, 5, 0.05, 0.02);
        crashMidReadyRate = 0.002;
        for (int i = 0; i < steps; i++) {
            double r = random.nextDouble();
            if (r < 0.50 && network.hasDue()) {
                deliverSome(1 + random.nextInt(8));
            } else if (r < 0.85 - faultRate) {
                tickRandom();
            } else if (r < 0.93 - faultRate) {
                proposeRandom();
            } else if (r < 1 - faultRate) {
                readRandom();
            } else {
                faultRandom();
            }
            endStep();
        }
    }

    /**
     * Heals everything, restarts every crashed node and turns faults off, clock skew and congestion
     * included: a tick step now ticks every node once, and a delivery step delivers everything due. Then the cluster must converge within {@code steps} steps: one
     * leader that every node follows in its term, identical logs, everything committed and applied, and
     * every acknowledged proposal applied on every node. Returns the steps it took.
     */
    public int checkLiveness(int steps) {
        network.heal();
        network.setFaults(false, 1, 0, 0);
        crashMidReadyRate = 0;
        for (SimNode n : nodes) {
            if (!n.isUp()) {
                restart(n.id);
            }
        }
        record("liveness: healed, all up, faults off");
        for (int i = 0; i <= steps; i++) {
            if (converged()) {
                checkAcknowledgedEverywhere();
                record("converged after " + i + " fault-free steps");
                convergedAfter = i;
                return i;
            }
            if (random.nextDouble() < 0.6 && network.hasDue()) {
                deliverSome(Integer.MAX_VALUE);
            } else {
                for (SimNode n : nodes) {
                    tick(n.id);
                }
            }
            endStep();
        }
        throw fail("liveness: not converged after %d fault-free steps".formatted(steps));
    }

    /** One leader followed by all, identical logs, all committed and applied. */
    private boolean converged() {
        List<SimNode> leaders = liveLeaders();
        if (leaders.size() != 1) {
            return false;
        }
        RaftCore leader = leaders.getFirst().core;
        List<LogEntry> log = leaders.getFirst().storage.entries();
        if (leader.commit() != leader.lastIndex()) {
            return false;
        }
        for (SimNode n : nodes) {
            RaftCore c = n.core;
            if (c == null || c.term() != leader.term() || c.leader() != leader.id() || c.commit() != leader.commit()
                    || n.applied.size() != c.commit() || !n.storage.entries().equals(log)) {
                return false;
            }
        }
        return true;
    }

    private void checkAcknowledgedEverywhere() {
        for (SimNode n : nodes) {
            for (Proposal p : acknowledged) {
                if (p.index > n.applied.size()) {
                    fail("liveness: node %d applied only %d entries; acknowledged index %d is missing"
                            .formatted(n.id, n.applied.size(), p.index));
                }
                LogEntry e = n.applied.get((int) p.index - 1);
                if (e.term() != p.term || !Arrays.equals(e.command(), p.command)) {
                    fail("liveness: node %d applied %s at %d, not the acknowledged %s".formatted(
                            n.id, e, p.index, Bytes.describe(p.command)));
                }
            }
        }
    }

    private void deliverSome(int max) {
        for (int n = max; n > 0 && network.hasDue(); n--) {
            RaftMessage m = network.takeDue();
            if (m != null) {
                deliver(m);
            }
        }
    }

    private void tickRandom() {
        List<SimNode> up = Arrays.stream(nodes).filter(SimNode::isUp).toList();
        if (!up.isEmpty()) {
            tick(up.get(random.nextInt(up.size())).id);
        }
    }

    private void proposeRandom() {
        List<SimNode> leaders = liveLeaders();
        if (!leaders.isEmpty()) {
            propose(leaders.get(random.nextInt(leaders.size())).id, "c" + nextCommand++);
        }
    }

    private void readRandom() {
        List<SimNode> leaders = liveLeaders();
        if (!leaders.isEmpty()) {
            readIndex(leaders.get(random.nextInt(leaders.size())).id, nextCtx++);
        }
    }

    private void faultRandom() {
        double f = random.nextDouble();
        List<SimNode> up = Arrays.stream(nodes).filter(SimNode::isUp).toList();
        List<SimNode> down = Arrays.stream(nodes).filter(n -> !n.isUp()).toList();
        if (f < 0.25 && !up.isEmpty()) {
            crash(up.get(random.nextInt(up.size())).id);
        } else if (f < 0.55 && !down.isEmpty()) {
            restart(down.get(random.nextInt(down.size())).id);
        } else if (f < 0.75) {
            Set<Integer> side = new HashSet<>();
            for (int id : ids) {
                if (random.nextBoolean()) {
                    side.add(id);
                }
            }
            partition(side);
        } else {
            heal();
        }
    }

    // ---------------------------------------------------------------- manual control

    /** Ticks node {@code id} once. */
    public void tick(int id) {
        node(id).core().tick();
        record("tick " + id);
        afterAction();
    }

    /** Ticks every running node once, {@code rounds} times. */
    public void tickAll(int rounds) {
        for (int r = 0; r < rounds; r++) {
            for (SimNode n : nodes) {
                if (n.isUp()) {
                    tick(n.id);
                }
            }
        }
    }

    /** Delivers messages, one step of delay each, until none is in flight. */
    public void deliverAll() {
        for (int guard = 0; !network.isEmpty(); guard++) {
            if (guard > 100_000) {
                fail("messages never stopped flowing");
            }
            network.advance();
            while (network.hasDue()) {
                RaftMessage m = network.takeDue();
                if (m != null) {
                    deliver(m);
                }
            }
        }
    }

    /** Delivers, in the order sent, every in-flight message {@code which} accepts; returns them. */
    public List<RaftMessage> deliverWhere(Predicate<RaftMessage> which) {
        List<RaftMessage> taken = network.takeWhere(which);
        for (RaftMessage m : taken) {
            deliver(m);
        }
        return taken;
    }

    /** Drops every in-flight message {@code which} accepts; returns how many. */
    public int dropWhere(Predicate<RaftMessage> which) {
        int n = network.dropWhere(which);
        record("dropped " + n + " messages");
        return n;
    }

    /**
     * Ticks the running nodes among {@code among} (all, if none are given) round-robin and delivers,
     * until exactly one of them leads and the others of them that it can reach follow it. Returns its id.
     */
    public int awaitLeader(int maxRounds, Integer... among) {
        Set<Integer> group = among.length == 0 ? new HashSet<>(ids) : Set.of(among);
        for (int round = 0; round < maxRounds; round++) {
            for (SimNode n : nodes) {
                if (n.isUp() && group.contains(n.id)) {
                    tick(n.id);
                }
            }
            deliverAll();
            List<SimNode> leaders = liveLeaders().stream().filter(n -> group.contains(n.id)).toList();
            if (leaders.size() == 1) {
                RaftCore leader = leaders.getFirst().core;
                boolean followed = Arrays.stream(nodes)
                        .filter(n -> n.isUp() && group.contains(n.id) && network.connected(n.id, leader.id()))
                        .allMatch(n -> n.core.term() == leader.term() && n.core.leader() == leader.id());
                if (followed) {
                    return leader.id();
                }
            }
        }
        throw fail("no leader among %s after %d rounds: %s".formatted(group, maxRounds, describeNodes()));
    }

    /**
     * Ticks every running node and delivers, round by round, until the cluster has converged: one
     * leader followed by all, identical logs, everything committed and applied. Returns the rounds.
     */
    public int awaitConvergence(int maxRounds) {
        for (int round = 0; round < maxRounds; round++) {
            if (converged()) {
                return round;
            }
            tickAll(1);
            deliverAll();
        }
        throw fail("not converged after %d rounds: %s".formatted(maxRounds, describeNodes()));
    }

    /** Ticks node {@code id} alone until it starts a campaign, then delivers everything. */
    public void campaign(int id) {
        RaftCore core = node(id).core();
        for (int i = 0; core.role() == Role.FOLLOWER; i++) {
            if (i > 1_000) {
                fail("node " + id + " never campaigned");
            }
            tick(id);
        }
        deliverAll();
    }

    /** Proposes {@code command} at node {@code id}; returns the index, or -1 if it isn't the leader. */
    public long propose(int id, String command) {
        SimNode n = node(id);
        byte[] bytes = Bytes.utf8(command);
        try {
            long index = n.core().propose(bytes);
            n.proposals.put(index, new Proposal(id, index, n.core.term(), bytes));
            record("propose %s at %d -> index %d".formatted(command, id, index));
            afterAction();
            return index;
        } catch (NotLeaderException e) {
            return -1;
        }
    }

    /** Asks node {@code id} for a read point with {@code ctx}; false if it isn't the leader. */
    public boolean readIndex(int id, long ctx) {
        SimNode n = node(id);
        try {
            n.core().readIndex(ctx);
        } catch (NotLeaderException e) {
            return false;
        }
        readChecks.add(new ReadCheck(id, ctx, latestAcknowledged));
        record("readIndex ctx %d at %d (must cover %d)".formatted(ctx, id, latestAcknowledged));
        afterAction();
        return true;
    }

    /** Crashes node {@code id}: its core, applied list and pending requests are gone; storage stays. */
    public void crash(int id) {
        SimNode n = node(id);
        n.core = null;
        n.applied.clear();
        n.proposals.clear();
        n.readStates.clear();
        readChecks.removeIf(c -> c.node == id);
        crashes++;
        record("crash " + id);
    }

    /** Restarts node {@code id} from its storage. */
    public void restart(int id) {
        SimNode n = node(id);
        if (n.isUp()) {
            throw new IllegalStateException("node " + id + " is already up");
        }
        start(n);
        record("restart " + id + " at term " + n.core.term());
        afterAction();
    }

    private void start(SimNode n) {
        RaftCore.Config config = RaftCore.Config.of(n.id, ids).withPreVote(preVote).withMaxMessageBytes(maxMessageBytes);
        n.core = new RaftCore(config, n.storage, random.split());
        n.checkedCommit = 0;
        n.verifiedTerm = -1;
    }

    /** Partitions the network: {@code side} against everyone else. */
    public void partition(Set<Integer> side) {
        network.partition(side);
        partitions++;
        record("partition " + side + " | rest");
    }

    /** Partitions the network: {@code side} against everyone else. */
    public void partition(Integer... side) {
        partition(Set.of(side));
    }

    /** Removes the partition. */
    public void heal() {
        network.heal();
        record("heal");
    }

    // ---------------------------------------------------------------- state

    /** Node {@code id}. */
    public SimNode node(int id) {
        return nodes[id - 1];
    }

    /** The running nodes that think they lead. */
    public List<SimNode> liveLeaders() {
        return Arrays.stream(nodes).filter(n -> n.isUp() && n.core.role() == Role.LEADER).toList();
    }

    /** Every message delivered so far, in order. */
    public List<RaftMessage> delivered() {
        return List.copyOf(delivered);
    }

    /** The leader of each term so far, as observed after every step. */
    public Map<Long, Integer> leadersByTerm() {
        return Map.copyOf(leaderOfTerm);
    }

    /** The proposals whose proposer applied them. */
    public int acknowledgedCount() {
        return acknowledged.size();
    }

    /** How many fault-free steps {@link #checkLiveness} needed, or -1 before it ran. */
    public int convergedAfter() {
        return convergedAfter;
    }

    /** The highest commit index any node reached. */
    public int committedCount() {
        return committed.size();
    }

    /** How many crashes and partitions happened, and the traffic. */
    public String stats() {
        return "crashes %d, partitions %d, committed %d, acknowledged %d, %s"
                .formatted(crashes, partitions, committed.size(), acknowledged.size(), network.stats());
    }

    // ---------------------------------------------------------------- the step machinery

    private void deliver(RaftMessage m) {
        SimNode to = node(m.to());
        if (!to.isUp()) {
            return;
        }
        to.core.step(m);
        delivered.add(m);
        record("deliver " + m);
        afterAction();
    }

    private void endStep() {
        step++;
        network.advance();
    }

    private void afterAction() {
        processReadies();
        checkInvariants();
    }

    private void processReadies() {
        boolean any = true;
        while (any) {
            any = false;
            for (SimNode n : nodes) {
                if (n.isUp() && n.core.hasReady()) {
                    handleReady(n);
                    any = true;
                }
            }
        }
    }

    /** What a runtime does with a Ready: persist, then send, then apply, then advance. */
    private void handleReady(SimNode n) {
        Ready rd = n.core.ready();
        n.storage.save(rd.hardState(), rd.truncateFrom(), rd.entries());
        if (rd.truncateFrom() != 0 || !rd.entries().isEmpty()) {
            logChanged[n.id - 1] = true;
        }
        if (crashMidReadyRate > 0 && random.nextDouble() < crashMidReadyRate) {
            record("crash %d after persisting, before sending %d messages".formatted(n.id, rd.messages().size()));
            crash(n.id);
            return;
        }
        for (RaftMessage m : rd.messages()) {
            network.send(m);
        }
        for (LogEntry e : rd.committedEntries()) {
            apply(n, e);
        }
        for (ReadState rs : rd.readStates()) {
            checkRead(n, rs);
        }
        n.core.advance(rd);
    }

    private void apply(SimNode n, LogEntry e) {
        int k = n.applied.size();
        if (e.index() != k + 1) {
            fail("node %d applied index %d after %d entries".formatted(n.id, e.index(), k));
        }
        if (k < appliedSequence.size()) {
            if (!appliedSequence.get(k).equals(e)) {
                fail("State Machine Safety: node %d applied %s at %d, another node applied %s"
                        .formatted(n.id, e, e.index(), appliedSequence.get(k)));
            }
        } else {
            appliedSequence.add(e);
        }
        n.applied.add(e);
        Proposal p = n.proposals.remove(e.index());
        if (p != null && p.term == e.term() && Arrays.equals(p.command, e.command())) {
            acknowledged.add(p);
            latestAcknowledged = Math.max(latestAcknowledged, p.index);
        }
    }

    private void checkRead(SimNode n, ReadState rs) {
        n.readStates.add(rs);
        ReadCheck check = null;
        for (ReadCheck c : readChecks) {
            if (c.node == n.id && c.ctx == rs.ctx()) {
                check = c;
            }
        }
        if (check == null) {
            fail("node %d produced read state %s nobody asked for".formatted(n.id, rs));
        }
        readChecks.remove(check);
        if (rs.index() < check.mustCover) {
            fail("linearizability: read ctx %d at node %d got index %d, but index %d was acknowledged before it was asked"
                    .formatted(rs.ctx(), n.id, rs.index(), check.mustCover));
        }
    }

    // ---------------------------------------------------------------- invariants

    private void checkInvariants() {
        for (SimNode n : nodes) {
            if (!n.isUp()) {
                continue;
            }
            RaftCore c = n.core;
            if (c.role() == Role.LEADER) {
                Integer previous = leaderOfTerm.putIfAbsent(c.term(), n.id);
                if (previous != null && previous != n.id) {
                    fail("Election Safety: nodes %d and %d both led term %d".formatted(previous, n.id, c.term()));
                }
            }
            for (long i = n.checkedCommit + 1; i <= c.commit(); i++) {
                LogEntry e = c.entry(i);
                if (i <= committed.size()) {
                    if (!committed.get((int) i - 1).equals(e)) {
                        fail("node %d committed %s at %d, but %s was committed there before"
                                .formatted(n.id, e, i, committed.get((int) i - 1)));
                    }
                    committedInTerm.set((int) i - 1, Math.min(committedInTerm.get((int) i - 1), c.term()));
                } else {
                    committed.add(e);
                    committedInTerm.add(c.term());
                }
            }
            n.checkedCommit = c.commit();
        }
        for (SimNode n : nodes) {
            if (n.isUp() && n.core.role() == Role.LEADER) {
                checkLeaderCompleteness(n);
            }
        }
        checkLogMatching();
    }

    /** A leader of term T holds every entry committed in a term before T. Leaders never drop entries. */
    private void checkLeaderCompleteness(SimNode n) {
        RaftCore c = n.core;
        if (n.verifiedTerm != c.term()) {
            n.verifiedTerm = c.term();
            n.verifiedUpTo = 0;
        }
        for (long i = n.verifiedUpTo + 1; i <= committed.size(); i++) {
            if (committedInTerm.get((int) i - 1) < c.term()) {
                LogEntry expected = committed.get((int) i - 1);
                if (i > c.lastIndex() || !c.entry(i).equals(expected)) {
                    fail("Leader Completeness: node %d leads term %d without committed entry %s".formatted(n.id, c.term(), expected));
                }
            }
            n.verifiedUpTo = i;
        }
    }

    /** Two persisted logs that agree on (index, term) somewhere are identical up to there. */
    private void checkLogMatching() {
        for (int a = 0; a < nodes.length; a++) {
            for (int b = a + 1; b < nodes.length; b++) {
                if (!logChanged[a] && !logChanged[b]) {
                    continue;
                }
                List<LogEntry> la = nodes[a].storage.entries();
                List<LogEntry> lb = nodes[b].storage.entries();
                int last = -1;
                for (int i = Math.min(la.size(), lb.size()) - 1; i >= 0; i--) {
                    if (la.get(i).term() == lb.get(i).term()) {
                        last = i;
                        break;
                    }
                }
                for (int i = 0; i <= last; i++) {
                    if (!la.get(i).equals(lb.get(i))) {
                        fail("Log Matching: nodes %d and %d agree on (%d, %d) but differ at %d: %s vs %s".formatted(
                                a + 1, b + 1, last + 1, la.get(last).term(), i + 1, la.get(i), lb.get(i)));
                    }
                }
            }
        }
        Arrays.fill(logChanged, false);
    }

    // ---------------------------------------------------------------- reporting

    private void record(String event) {
        if (trace.size() == 60) {
            trace.removeFirst();
        }
        trace.addLast("step " + step + ": " + event);
    }

    private String describeNodes() {
        StringBuilder sb = new StringBuilder();
        for (SimNode n : nodes) {
            sb.append("\n  ").append(n.isUp() ? n.core.toString() : "node " + n.id + " down")
                    .append(" log=").append(n.storage.lastIndex());
        }
        return sb.toString();
    }

    private AssertionError fail(String message) {
        throw new AssertionError("seed %d, step %d: %s%nnodes:%s%nlast events:%n  %s%nreplay with -Dlsmkv.raft.seed=%d"
                .formatted(seed, step, message, describeNodes(), String.join("\n  ", trace), seed));
    }
}
