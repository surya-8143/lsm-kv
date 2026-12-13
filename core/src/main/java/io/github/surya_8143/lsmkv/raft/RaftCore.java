package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntries;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntriesResp;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVote;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVoteResp;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.random.RandomGenerator;

/**
 * One Raft node's protocol logic, as a deterministic state machine in the style of etcd/raft.
 *
 * <p>There are no threads, clocks or I/O inside. The caller drives it with three inputs:
 * <ul>
 *   <li>{@link #tick()}: one unit of logical time has passed;
 *   <li>{@link #step(RaftMessage)}: a message from another node arrived;
 *   <li>{@link #propose(byte[])} and {@link #readIndex(long)}: a client request, on the leader.
 * </ul>
 * and collects the outputs with {@link #ready()}, which returns everything the node wants done. The
 * caller must handle a {@link Ready} in this order, then call {@link #advance(Ready)}:
 * <ol>
 *   <li>persist its hard state and entries (truncating first if asked);
 *   <li>send its messages;
 *   <li>apply its committed entries, and answer its read states once applied that far.
 * </ol>
 * <b>Persisting before sending is what makes the protocol safe across crashes</b>: a vote or an
 * acknowledgement must never leave the node before the state it promises is on disk. Committed
 * entries may include entries of the same Ready (a single node commits as soon as it appends), which
 * is why applying comes after persisting. No other method may be called between {@code ready()} and
 * {@code advance()}.
 *
 * <p>What it implements, by the Raft paper's sections (Figure 2 is mapped in DESIGN.md):
 * <ul>
 *   <li>Elections (§5.2) with randomized timeouts in [{@code electionTicks}, 2 × {@code electionTicks})
 *       ticks, the election restriction (§5.4.1), and <b>pre-vote</b> (thesis §9.6): a node first asks
 *       whether it could win, without anyone changing term, so a node returning from a partition
 *       doesn't depose a working leader.
 *   <li><b>Check-quorum</b>: a leader that hasn't heard from a majority within {@code electionTicks}
 *       steps down; and a node that heard from a leader within {@code electionTicks} ignores vote
 *       requests for a higher term (its "lease").
 *   <li>Log replication (§5.3) with etcd's two modes per follower: <em>probe</em> (one message at a
 *       time while finding where the logs agree, using the follower's conflict hints) and
 *       <em>replicate</em> (stream new entries optimistically, up to {@code maxInflightMessages}
 *       unacknowledged messages). A heartbeat resends what a follower hasn't acknowledged since the
 *       previous heartbeat, so lost messages are repaired.
 *   <li>The commit rule (§5.4.2): a leader commits only entries of its own term by counting replicas,
 *       and appends a no-op when elected so that earlier entries commit with it (§8).
 *   <li>Linearizable reads without writing to the log (thesis §6.4, etcd's ReadOnlySafe):
 *       {@link #readIndex(long)}.
 * </ul>
 *
 * <p>Not thread-safe: one thread owns it.
 */
public final class RaftCore {

    /** "No node", for the leader hint and the vote. */
    public static final int NONE = HardState.NO_VOTE;

    /** A node's role. */
    public enum Role {
        /** Follows a leader, or waits for one. */
        FOLLOWER,
        /** Asks, without changing term, whether it could win an election. */
        PRE_CANDIDATE,
        /** Campaigns for votes in a new term. */
        CANDIDATE,
        /** Accepts proposals and replicates them. */
        LEADER
    }

    /**
     * A node's fixed settings.
     *
     * @param id this node's id, one of {@code voters}
     * @param voters every node of the cluster, this one included
     * @param electionTicks the minimum election timeout; timeouts are drawn from [n, 2n)
     * @param heartbeatTicks how often a leader sends heartbeats; less than {@code electionTicks}
     * @param maxMessageBytes roughly how many bytes of entries one AppendEntries carries (at least one
     *     entry is always sent)
     * @param maxInflightMessages how many AppendEntries with entries may be unacknowledged per follower
     *     in replicate mode
     * @param preVote whether to run a pre-vote before each election
     */
    public record Config(int id, List<Integer> voters, int electionTicks, int heartbeatTicks, long maxMessageBytes,
            int maxInflightMessages, boolean preVote) {

        /** Validates the settings and copies {@code voters}. */
        public Config {
            voters = List.copyOf(voters);
            if (id < 0 || !voters.contains(id)) {
                throw new IllegalArgumentException("id %d must be a non-negative member of %s".formatted(id, voters));
            }
            if (voters.stream().distinct().count() != voters.size() || voters.stream().anyMatch(v -> v < 0)) {
                throw new IllegalArgumentException("voters must be distinct and non-negative: " + voters);
            }
            if (heartbeatTicks < 1 || electionTicks <= heartbeatTicks) {
                throw new IllegalArgumentException("need 1 <= heartbeatTicks (%d) < electionTicks (%d)"
                        .formatted(heartbeatTicks, electionTicks));
            }
            if (maxMessageBytes < 1 || maxInflightMessages < 1) {
                throw new IllegalArgumentException("maxMessageBytes (%d) and maxInflightMessages (%d) must be positive"
                        .formatted(maxMessageBytes, maxInflightMessages));
            }
        }

        /**
         * The defaults: elections after 10-19 ticks, heartbeats every 2, 1 MiB messages, 64 in flight per
         * follower, pre-vote on.
         */
        public static Config of(int id, List<Integer> voters) {
            return new Config(id, voters, 10, 2, 1 << 20, 64, true);
        }

        /** A copy with {@code preVote} set. */
        public Config withPreVote(boolean on) {
            return new Config(id, voters, electionTicks, heartbeatTicks, maxMessageBytes, maxInflightMessages, on);
        }

        /** A copy with {@code maxMessageBytes} set. */
        public Config withMaxMessageBytes(long bytes) {
            return new Config(id, voters, electionTicks, heartbeatTicks, bytes, maxInflightMessages, preVote);
        }
    }

    /** The leader's view of one follower (etcd's Progress). */
    private static final class Progress {
        /** The highest index known to match the leader's log. */
        long match;
        /** The next index to send. */
        long next;
        /** Probe mode: find the match point one message at a time. Otherwise replicate (stream). */
        boolean probe = true;
        /** In probe mode, a probe is in flight; wait for its answer or the next heartbeat. */
        boolean paused;
        /** {@link #match} at the previous heartbeat, to notice a follower that stopped progressing. */
        long matchAtLastHeartbeat;
        /** Whether it answered since the last check-quorum. */
        boolean recentActive;
        /** In replicate mode, the last index of each unacknowledged AppendEntries, oldest first. */
        final ArrayDeque<Long> inflight = new ArrayDeque<>();
    }

    /** A read waiting for a majority to confirm this node is still the leader. */
    private record PendingRead(long ctx, long index, boolean[] acks) {}

    private final Config config;
    private final int[] voters;
    private final int self;
    private final int quorum;
    private final RandomGenerator random;
    private final RaftLog log;

    private long term;
    private int votedFor;
    private long commit;
    private long applied;
    private Role role = Role.FOLLOWER;
    private int leader = NONE;

    private int electionElapsed;
    private int heartbeatElapsed;
    private int randomizedElectionTimeout;

    /** Per voter position: 0 = no answer yet, 1 = granted, -1 = rejected. */
    private final int[] votes;
    private final Progress[] progress;

    private final ArrayDeque<PendingRead> pendingReads = new ArrayDeque<>();
    private final ArrayList<Long> readsAwaitingTermCommit = new ArrayList<>();
    private boolean appendsPending;

    private ArrayList<RaftMessage> messages = new ArrayList<>();
    private ArrayList<ReadState> readStates = new ArrayList<>();
    private HardState savedHardState;
    private boolean readyOutstanding;

    /** Starts a node from {@code storage}, with nothing applied yet. */
    public RaftCore(Config config, RaftStorage storage, RandomGenerator random) {
        this(config, storage, random, 0);
    }

    /**
     * Starts a node from what {@code storage} holds, as a follower in its saved term.
     *
     * @param applied the last index the state machine already applied (it survived the restart); the
     *     first Ready re-emits committed entries after it
     */
    public RaftCore(Config config, RaftStorage storage, RandomGenerator random, long applied) {
        this.config = Objects.requireNonNull(config, "config");
        this.random = Objects.requireNonNull(random, "random");
        this.voters = config.voters().stream().mapToInt(Integer::intValue).sorted().toArray();
        this.self = Arrays.binarySearch(voters, config.id());
        this.quorum = voters.length / 2 + 1;
        this.votes = new int[voters.length];
        this.progress = new Progress[voters.length];
        HardState hs = storage.hardState();
        this.log = RaftLog.restore(storage.entries());
        if (hs.commit() > log.lastIndex()) {
            throw new IllegalStateException("saved commit %d is past the saved log's end %d"
                    .formatted(hs.commit(), log.lastIndex()));
        }
        if (applied < 0 || applied > hs.commit()) {
            throw new IllegalArgumentException("applied %d outside [0, commit %d]".formatted(applied, hs.commit()));
        }
        this.term = hs.term();
        this.votedFor = hs.votedFor();
        this.commit = hs.commit();
        this.applied = applied;
        this.savedHardState = hs;
        resetRandomizedElectionTimeout();
    }

    // ---------------------------------------------------------------- inputs

    /** Advances logical time by one tick: election timeouts, heartbeats and check-quorum run on ticks. */
    public void tick() {
        checkNoReadyOutstanding();
        if (role == Role.LEADER) {
            tickLeader();
            return;
        }
        electionElapsed++;
        if (electionElapsed >= randomizedElectionTimeout) {
            electionElapsed = 0;
            campaign(config.preVote());
        }
    }

    /** Handles a message from another node. Messages from nodes outside the cluster are ignored. */
    public void step(RaftMessage m) {
        checkNoReadyOutstanding();
        Objects.requireNonNull(m, "message");
        if (m.to() != config.id()) {
            throw new IllegalArgumentException("message for node %d delivered to node %d: %s".formatted(m.to(), config.id(), m));
        }
        int from = Arrays.binarySearch(voters, m.from());
        if (from < 0 || from == self) {
            return;
        }
        if (m.term() > term) {
            if (m instanceof RequestVote && inLease()) {
                // We heard from a leader less than an election timeout ago; a node that wants a new term
                // is probably returning from a partition. Don't let it depose the leader.
                return;
            }
            boolean preVoteTerm = (m instanceof RequestVote rv && rv.preVote())
                    || (m instanceof RequestVoteResp r && r.preVote() && r.granted());
            if (!preVoteTerm) {
                // A pre-vote request carries the term it would campaign in, and a granted pre-vote
                // echoes it: neither means anyone is actually in that term yet.
                becomeFollower(m.term(), m instanceof AppendEntries ? m.from() : NONE);
            }
        } else if (m.term() < term) {
            // A stale sender: answer requests with our term so it learns it is behind; drop replies.
            if (m instanceof AppendEntries a) {
                send(new AppendEntriesResp(term, config.id(), m.from(), false, 0, a.prevIndex(), 0, 0, 0));
            } else if (m instanceof RequestVote rv) {
                send(new RequestVoteResp(term, config.id(), m.from(), false, rv.preVote()));
            }
            return;
        }
        switch (m) {
            case RequestVote rv -> handleRequestVote(rv);
            case RequestVoteResp r -> handleVoteResponse(from, r);
            case AppendEntries a -> handleAppendEntries(a);
            case AppendEntriesResp r -> handleAppendResponse(from, r);
        }
    }

    /**
     * Appends {@code command} to the leader's log and starts replicating it.
     *
     * @return the entry's index; the command took effect once an entry at that index with this term is
     *     applied (another leader may overwrite an uncommitted entry)
     * @throws NotLeaderException if this node isn't the leader
     */
    public long propose(byte[] command) {
        checkNoReadyOutstanding();
        Objects.requireNonNull(command, "command");
        if (command.length == 0) {
            throw new IllegalArgumentException("an empty command is reserved for the leader's no-op");
        }
        if (role != Role.LEADER) {
            throw new NotLeaderException(leader);
        }
        long index = log.lastIndex() + 1;
        log.append(new LogEntry(index, term, command));
        appendsPending = true;
        maybeCommit();
        return index;
    }

    /**
     * Asks for a linearizable read point: once a majority confirms this node is still the leader, a
     * {@link ReadState} with {@code ctx} appears in a Ready. Its index is the commit index at the time
     * of this call; a read served after applying up to it sees every write acknowledged before the call.
     *
     * <p>A new leader doesn't know which earlier entries are committed until its no-op commits, so a
     * request made before that waits for it. A single-node cluster answers in the next Ready.
     *
     * @param ctx the caller's non-zero id for this request, unique among requests still pending
     * @throws NotLeaderException if this node isn't the leader; pending requests are dropped silently
     *     if it loses leadership later, so callers need a timeout
     */
    public void readIndex(long ctx) {
        checkNoReadyOutstanding();
        if (ctx == 0) {
            throw new IllegalArgumentException("ctx 0 means 'no read' in messages");
        }
        if (role != Role.LEADER) {
            throw new NotLeaderException(leader);
        }
        if (readsAwaitingTermCommit.contains(ctx) || pendingReads.stream().anyMatch(r -> r.ctx() == ctx)) {
            throw new IllegalArgumentException("read ctx " + ctx + " is already pending");
        }
        if (log.term(commit) != term) {
            readsAwaitingTermCommit.add(ctx);
            return;
        }
        startRead(ctx);
    }

    // ---------------------------------------------------------------- outputs

    /** Whether {@link #ready()} has anything in it. */
    public boolean hasReady() {
        return appendsPending
                || !messages.isEmpty()
                || !readStates.isEmpty()
                || !hardState().equals(savedHardState)
                || log.stableIndex() < log.lastIndex()
                || log.pendingTruncate() != 0
                || applied < commit;
    }

    /**
     * Everything the node wants done since the last Ready (see the class description for the order).
     * {@link #advance(Ready)} must follow before any other call.
     */
    public Ready ready() {
        checkNoReadyOutstanding();
        flushAppends();
        HardState hs = hardState();
        Ready rd = new Ready(
                hs.equals(savedHardState) ? null : hs,
                log.pendingTruncate(),
                log.unstableEntries(),
                messages,
                log.entries(applied + 1, commit),
                readStates);
        messages = new ArrayList<>();
        readStates = new ArrayList<>();
        readyOutstanding = true;
        return rd;
    }

    /** Records that {@code rd} was handled: its state persisted, messages sent, entries applied. */
    public void advance(Ready rd) {
        if (!readyOutstanding) {
            throw new IllegalStateException("advance without an outstanding ready()");
        }
        if (rd.hardState() != null) {
            savedHardState = rd.hardState();
        }
        log.stableTo(rd.entries().isEmpty() ? log.stableIndex() : rd.entries().getLast().index());
        if (!rd.committedEntries().isEmpty()) {
            applied = rd.committedEntries().getLast().index();
        }
        readyOutstanding = false;
    }

    // ---------------------------------------------------------------- state, for runtimes and tests

    /** This node's id. */
    public int id() {
        return config.id();
    }

    /** The current role. */
    public Role role() {
        return role;
    }

    /** The current term. */
    public long term() {
        return term;
    }

    /** The leader this node knows of in its term, or {@link #NONE}. */
    public int leader() {
        return leader;
    }

    /** The node voted for in the current term, or {@link #NONE}. */
    public int votedFor() {
        return votedFor;
    }

    /** The highest index known to be committed. */
    public long commit() {
        return commit;
    }

    /** The highest index handed out for applying (in a Ready that was advanced). */
    public long applied() {
        return applied;
    }

    /** The index of the last log entry. */
    public long lastIndex() {
        return log.lastIndex();
    }

    /** The entry at {@code index}, in [0, {@link #lastIndex()}]. */
    public LogEntry entry(long index) {
        return log.entry(index);
    }

    /** The state to persist: term, vote and commit. */
    public HardState hardState() {
        return new HardState(term, votedFor, commit);
    }

    @Override
    public String toString() {
        return "RaftCore[id=%d, %s, term=%d, leader=%d, last=%d, commit=%d, applied=%d]"
                .formatted(config.id(), role, term, leader, log.lastIndex(), commit, applied);
    }

    // ---------------------------------------------------------------- roles

    private void becomeFollower(long newTerm, int newLeader) {
        reset(newTerm);
        role = Role.FOLLOWER;
        leader = newLeader;
    }

    private void becomePreCandidate() {
        // Term and vote stay as they are: a pre-vote changes nothing anyone has persisted.
        role = Role.PRE_CANDIDATE;
        leader = NONE;
        Arrays.fill(votes, 0);
        dropReads();
        resetRandomizedElectionTimeout();
    }

    private void becomeCandidate() {
        reset(term + 1);
        role = Role.CANDIDATE;
        votedFor = config.id();
    }

    private void becomeLeader() {
        reset(term);
        role = Role.LEADER;
        leader = config.id();
        for (int i = 0; i < voters.length; i++) {
            if (i != self) {
                Progress p = new Progress();
                p.next = log.lastIndex() + 1;
                progress[i] = p;
            }
        }
        // The no-op: entries from earlier terms can only commit together with one from this term.
        log.append(LogEntry.noop(log.lastIndex() + 1, term));
        maybeCommit();
        for (int i = 0; i < voters.length; i++) {
            if (i != self) {
                sendAppend(i, 0);
            }
        }
    }

    /** Moves to {@code newTerm} (forgetting the vote if the term changes) and resets timers and votes. */
    private void reset(long newTerm) {
        if (newTerm != term) {
            term = newTerm;
            votedFor = NONE;
        }
        leader = NONE;
        electionElapsed = 0;
        heartbeatElapsed = 0;
        resetRandomizedElectionTimeout();
        Arrays.fill(votes, 0);
        Arrays.fill(progress, null);
        appendsPending = false;
        dropReads();
    }

    private void resetRandomizedElectionTimeout() {
        randomizedElectionTimeout = config.electionTicks() + random.nextInt(config.electionTicks());
    }

    private void dropReads() {
        pendingReads.clear();
        readsAwaitingTermCommit.clear();
    }

    /** Whether this node heard from a leader within the minimum election timeout. */
    private boolean inLease() {
        return leader != NONE && electionElapsed < config.electionTicks();
    }

    // ---------------------------------------------------------------- elections

    private void campaign(boolean pre) {
        long voteTerm;
        if (pre) {
            becomePreCandidate();
            voteTerm = term + 1;
        } else {
            becomeCandidate();
            voteTerm = term;
        }
        votes[self] = 1;
        if (tallyAndAct()) {
            return;
        }
        for (int i = 0; i < voters.length; i++) {
            if (i != self) {
                send(new RequestVote(voteTerm, config.id(), voters[i], log.lastIndex(), log.lastTerm(), pre));
            }
        }
    }

    private void handleRequestVote(RequestVote rv) {
        // Pre-vote: grant if the candidate could legitimately start a higher term. Real vote (same
        // term by now): at most one per term, and none while we know a leader of this term.
        boolean canVote = votedFor == rv.from()
                || (votedFor == NONE && leader == NONE)
                || (rv.preVote() && rv.term() > term);
        if (canVote && log.isUpToDate(rv.lastTerm(), rv.lastIndex())) {
            send(new RequestVoteResp(rv.term(), config.id(), rv.from(), true, rv.preVote()));
            if (!rv.preVote()) {
                votedFor = rv.from();
                electionElapsed = 0;
            }
        } else {
            send(new RequestVoteResp(term, config.id(), rv.from(), false, rv.preVote()));
        }
    }

    private void handleVoteResponse(int from, RequestVoteResp r) {
        boolean relevant = switch (role) {
            case PRE_CANDIDATE -> r.preVote() && r.term() == (r.granted() ? term + 1 : term);
            case CANDIDATE -> !r.preVote() && r.term() == term;
            default -> false;
        };
        if (!relevant || votes[from] != 0) {
            return;
        }
        votes[from] = r.granted() ? 1 : -1;
        tallyAndAct();
    }

    /** Acts on the votes so far: wins, loses, or keeps waiting. Returns whether the campaign ended. */
    private boolean tallyAndAct() {
        int granted = 0;
        int rejected = 0;
        for (int v : votes) {
            if (v > 0) {
                granted++;
            } else if (v < 0) {
                rejected++;
            }
        }
        if (granted >= quorum) {
            if (role == Role.PRE_CANDIDATE) {
                campaign(false);
            } else {
                becomeLeader();
            }
            return true;
        }
        if (rejected >= quorum) {
            becomeFollower(term, NONE);
            return true;
        }
        return false;
    }

    // ---------------------------------------------------------------- replication: follower side

    private void handleAppendEntries(AppendEntries a) {
        if (role == Role.LEADER) {
            throw new IllegalStateException("node %d is leader of term %d and got AppendEntries from %d in the same term"
                    .formatted(config.id(), term, a.from()));
        }
        if (role != Role.FOLLOWER) {
            becomeFollower(term, a.from());
        }
        leader = a.from();
        electionElapsed = 0;

        if (!log.matches(a.prevIndex(), a.prevTerm())) {
            long conflictIndex;
            long conflictTerm;
            if (a.prevIndex() > log.lastIndex()) {
                conflictIndex = log.lastIndex() + 1;
                conflictTerm = 0;
            } else {
                conflictTerm = log.term(a.prevIndex());
                conflictIndex = log.firstIndexOfTermAt(a.prevIndex());
            }
            send(new AppendEntriesResp(term, config.id(), a.from(), false, 0, a.prevIndex(), conflictIndex, conflictTerm,
                    a.readCtx()));
            return;
        }
        long last = a.prevIndex();
        for (LogEntry e : a.entries()) {
            if (e.index() != last + 1) {
                throw new IllegalArgumentException("entries don't follow prevIndex %d contiguously: %s".formatted(a.prevIndex(), a));
            }
            if (e.index() <= log.lastIndex()) {
                if (log.term(e.index()) != e.term()) {
                    if (e.index() <= commit) {
                        throw new IllegalStateException("node %d would truncate committed entry %d (commit %d) for %s"
                                .formatted(config.id(), e.index(), commit, e));
                    }
                    log.truncateFrom(e.index());
                    log.append(e);
                }
            } else {
                log.append(e);
            }
            last = e.index();
        }
        long newCommit = Math.min(a.commit(), last);
        if (newCommit > commit) {
            commit = newCommit;
        }
        send(new AppendEntriesResp(term, config.id(), a.from(), true, last, 0, 0, 0, a.readCtx()));
    }

    // ---------------------------------------------------------------- replication: leader side

    private void tickLeader() {
        heartbeatElapsed++;
        electionElapsed++;
        if (electionElapsed >= config.electionTicks()) {
            electionElapsed = 0;
            int active = 1;
            for (int i = 0; i < voters.length; i++) {
                if (i != self && progress[i].recentActive) {
                    active++;
                }
                if (i != self) {
                    progress[i].recentActive = false;
                }
            }
            if (active < quorum) {
                becomeFollower(term, NONE);
                return;
            }
        }
        if (heartbeatElapsed >= config.heartbeatTicks()) {
            heartbeatElapsed = 0;
            long ctx = pendingReads.isEmpty() ? 0 : pendingReads.getLast().ctx();
            for (int i = 0; i < voters.length; i++) {
                if (i != self) {
                    heartbeat(i, ctx);
                }
            }
        }
    }

    /**
     * A heartbeat to the follower at position {@code i}. In probe mode it re-sends the probe. In
     * replicate mode it is an empty AppendEntries at the follower's match point, which always succeeds,
     * unless the follower made no progress since the last heartbeat although entries are outstanding:
     * then those were probably lost, and it re-sends the first message's worth after the match point.
     */
    private void heartbeat(int i, long ctx) {
        Progress p = progress[i];
        if (p.probe) {
            p.paused = false;
            sendAppend(i, ctx);
        } else if (p.match < log.lastIndex() && p.match == p.matchAtLastHeartbeat) {
            // One message, not the whole window: the acknowledgement re-opens the window, and a slow
            // link isn't flooded with copies of what may only be delayed.
            p.next = p.match + 1;
            p.inflight.clear();
            sendAppend(i, ctx);
        } else {
            send(new AppendEntries(term, config.id(), voters[i], p.match, log.term(p.match), List.of(), commit, ctx));
        }
        p.matchAtLastHeartbeat = p.match;
    }

    /** Sends the follower at position {@code i} the entries from its next index, as the mode allows. */
    private void sendAppend(int i, long ctx) {
        Progress p = progress[i];
        if (p.probe && p.paused) {
            return;
        }
        long prev = p.next - 1;
        List<LogEntry> entries = log.slice(p.next, config.maxMessageBytes());
        send(new AppendEntries(term, config.id(), voters[i], prev, log.term(prev), entries, commit, ctx));
        if (p.probe) {
            p.paused = true;
        } else if (!entries.isEmpty()) {
            p.next = entries.getLast().index() + 1;
            p.inflight.addLast(entries.getLast().index());
        }
    }

    /**
     * Sends a follower in replicate mode everything it hasn't been sent, as far as the in-flight window
     * allows; a follower in probe mode gets a probe if none is outstanding.
     */
    private void replicate(int i) {
        Progress p = progress[i];
        if (p.probe) {
            sendAppend(i, 0);
            return;
        }
        while (p.next <= log.lastIndex() && p.inflight.size() < config.maxInflightMessages()) {
            sendAppend(i, 0);
        }
    }

    /** Sends proposals made since the last Ready to followers in replicate mode. */
    private void flushAppends() {
        if (!appendsPending) {
            return;
        }
        appendsPending = false;
        for (int i = 0; i < voters.length; i++) {
            if (i != self && progress[i].next <= log.lastIndex()) {
                replicate(i);
            }
        }
    }

    private void handleAppendResponse(int from, AppendEntriesResp r) {
        if (role != Role.LEADER) {
            return;
        }
        Progress p = progress[from];
        p.recentActive = true;
        if (r.readCtx() != 0) {
            ackRead(from, r.readCtx());
        }
        if (r.success()) {
            if (r.matchIndex() > log.lastIndex()) {
                throw new IllegalStateException("node %d acknowledged index %d past leader %d's last index %d"
                        .formatted(r.from(), r.matchIndex(), config.id(), log.lastIndex()));
            }
            p.match = Math.max(p.match, r.matchIndex());
            if (p.probe) {
                // Any success shows where the logs agree: stream from there.
                p.probe = false;
                p.paused = false;
                p.next = p.match + 1;
                p.inflight.clear();
            } else {
                p.next = Math.max(p.next, p.match + 1);
                while (!p.inflight.isEmpty() && p.inflight.peekFirst() <= p.match) {
                    p.inflight.removeFirst();
                }
            }
            maybeCommit();
            replicate(from);
        } else {
            // A stale rejection (etcd's MaybeDecrTo): in replicate mode, one for an index already known to
            // match; in probe mode, one for anything but the single outstanding probe at next - 1.
            if (p.probe ? r.rejectedIndex() != p.next - 1 : r.rejectedIndex() <= p.match) {
                return;
            }
            // Jump over the whole conflicting term rather than one entry per round trip.
            long hint = r.conflictIndex();
            if (r.conflictTerm() != 0) {
                long lastOfTerm = log.lastIndexOfTerm(r.conflictTerm());
                if (lastOfTerm != 0) {
                    hint = lastOfTerm + 1;
                }
            }
            // The rejected index didn't match, so the next probe goes below it.
            long upper = Math.max(p.match + 1, Math.min(r.rejectedIndex(), log.lastIndex() + 1));
            p.next = Math.clamp(hint, p.match + 1, upper);
            p.probe = true;
            p.paused = false;
            p.inflight.clear();
            sendAppend(from, 0);
        }
    }

    /**
     * Commits the highest index a majority holds, counting this leader's own log, but only if that
     * entry is from the current term (Raft §5.4.2, the Figure 8 rule). Entries before it commit with it.
     */
    private void maybeCommit() {
        long[] matches = new long[voters.length];
        for (int i = 0; i < voters.length; i++) {
            matches[i] = i == self ? log.lastIndex() : progress[i].match;
        }
        Arrays.sort(matches);
        long n = matches[voters.length - quorum];
        if (n > commit && log.term(n) == term) {
            boolean firstInTerm = log.term(commit) != term;
            commit = n;
            if (firstInTerm) {
                for (long ctx : readsAwaitingTermCommit) {
                    startRead(ctx);
                }
                readsAwaitingTermCommit.clear();
            }
        }
    }

    // ---------------------------------------------------------------- reads

    private void startRead(long ctx) {
        if (voters.length == 1) {
            readStates.add(new ReadState(ctx, commit));
            return;
        }
        boolean[] acks = new boolean[voters.length];
        acks[self] = true;
        pendingReads.addLast(new PendingRead(ctx, commit, acks));
        for (int i = 0; i < voters.length; i++) {
            if (i != self) {
                Progress p = progress[i];
                if (p.probe) {
                    // Probe at the probe point, not at match: an answer must not make us re-send the log.
                    long prev = p.next - 1;
                    send(new AppendEntries(term, config.id(), voters[i], prev, log.term(prev), List.of(), commit, ctx));
                } else {
                    send(new AppendEntries(term, config.id(), voters[i], p.match, log.term(p.match), List.of(), commit, ctx));
                }
            }
        }
    }

    /**
     * Records that the follower at position {@code from} answered a message carrying {@code ctx}. Once
     * a majority has, that read and every read registered before it are confirmed: each of those
     * messages left after the earlier reads were registered.
     */
    private void ackRead(int from, long ctx) {
        PendingRead target = null;
        for (PendingRead r : pendingReads) {
            if (r.ctx() == ctx) {
                target = r;
                break;
            }
        }
        if (target == null) {
            return;
        }
        target.acks()[from] = true;
        int acks = 0;
        for (boolean a : target.acks()) {
            if (a) {
                acks++;
            }
        }
        if (acks < quorum) {
            return;
        }
        while (true) {
            PendingRead r = pendingReads.removeFirst();
            readStates.add(new ReadState(r.ctx(), r.index()));
            if (r == target) {
                return;
            }
        }
    }

    // ---------------------------------------------------------------- helpers

    private void send(RaftMessage m) {
        messages.add(m);
    }

    private void checkNoReadyOutstanding() {
        if (readyOutstanding) {
            throw new IllegalStateException("handle the outstanding Ready and call advance() first");
        }
    }
}
