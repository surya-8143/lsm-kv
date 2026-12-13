package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.util.FramedRecord;
import java.io.Closeable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.SplittableRandom;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Runs a {@link RaftCore} for real: one thread owns the core and feeds it ticks, messages from the
 * {@link Transport} and client requests, all taken from one queue, and carries out each
 * {@link Ready} in the order the core requires: persist to the {@link RaftStorage}, send the
 * messages, apply committed entries to the {@link StateMachine} and answer the clients waiting on
 * them, answer confirmed reads, then {@code advance}.
 *
 * <p>Between Readies the thread takes every event waiting (up to {@value #MAX_EVENTS_PER_ROUND}), so
 * proposals that arrive together are persisted with one log sync and sent in shared messages: group
 * commit.
 *
 * <p>The commit index is saved lazily. Raft keeps it as volatile state (Figure 2 of the paper); what
 * must be durable is the term, the vote and the log. So the hard state is written only when the term
 * or vote changes, and a Ready whose only change is the commit index costs no sync. After a restart the
 * commit index is at least the state machine's {@code lastApplied()}, since only committed entries are
 * applied, and the leader tells the node the rest.
 *
 * <p>Futures complete on the Raft thread, so whatever runs on completion must be quick. Every request
 * also needs a timeout: a node partitioned away from the majority can't answer at all.
 */
public final class RaftServer implements Closeable {

    private static final System.Logger LOG = System.getLogger(RaftServer.class.getName());

    /** How often the core ticks unless configured otherwise: elections then time out in 100-200 ms. */
    public static final Duration DEFAULT_TICK = Duration.ofMillis(10);

    /** How many queued events are handled before the next Ready. */
    static final int MAX_EVENTS_PER_ROUND = 1024;

    private static final int QUEUE_CAPACITY = 65_536;

    /**
     * The largest command a proposal may carry: a log record holds the entry's index and term plus the
     * command, and must fit in one {@link FramedRecord}. A bigger entry would fail the log save and
     * stop the node, so it is refused before it reaches the log.
     */
    public static final int MAX_COMMAND_BYTES = FramedRecord.MAX_PAYLOAD_BYTES - LogEntry.HEADER_BYTES;

    /**
     * What the node looks like from outside, as of the end of the Raft thread's latest round.
     *
     * @param leader the leader this node knows of, or {@link RaftCore#NONE}
     * @param logSaves how many times the log or hard state was saved (each a sync), since start
     * @param running false once the server has stopped or failed
     */
    public record Status(int id, RaftCore.Role role, long term, int leader, long commit, long applied, long lastIndex,
            long logSaves, boolean running) {}

    private sealed interface Event {}

    private record Inbound(RaftMessage message) implements Event {}

    private record Propose(byte[] command, CompletableFuture<byte[]> future) implements Event {}

    private record Read(CompletableFuture<Void> future) implements Event {}

    private record Stop() implements Event {}

    /** A proposal waiting to be applied; several can wait on one index after leadership changes. */
    private record PendingWrite(long term, CompletableFuture<byte[]> future, PendingWrite next) {}

    private record ConfirmedRead(long index, CompletableFuture<Void> future) {}

    private final RaftCore core;
    private final RaftStorage storage;
    private final StateMachine stateMachine;
    private final Transport transport;
    private final long tickNanos;
    private final BlockingQueue<Event> events = new LinkedBlockingQueue<>(QUEUE_CAPACITY);
    private final Thread thread;

    // Only the Raft thread touches these.
    private final HashMap<Long, PendingWrite> writes = new HashMap<>();
    private final HashMap<Long, CompletableFuture<Void>> reads = new HashMap<>();
    private final PriorityQueue<ConfirmedRead> confirmedReads =
            new PriorityQueue<>(Comparator.comparingLong(ConfirmedRead::index));
    private long readsTerm;
    private long nextReadCtx = 1;
    private HardState durable;
    private long logSaves;
    private RaftCore.Role loggedRole;
    private long loggedTerm = -1;

    private volatile boolean started;
    private volatile boolean stopRequested;
    private volatile Throwable failure;
    private volatile Status status;

    /**
     * Restores a node from {@code storage} and {@code stateMachine}; {@link #start()} runs it.
     *
     * @param tick how often the core ticks; {@code config}'s election and heartbeat intervals count ticks
     * @throws IllegalStateException if the state machine has applied entries the log doesn't hold
     */
    public RaftServer(RaftCore.Config config, RaftStorage storage, StateMachine stateMachine, Transport transport,
            Duration tick) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.tickNanos = tick.toNanos();
        if (tickNanos <= 0) {
            throw new IllegalArgumentException("tick must be positive: " + tick);
        }
        long applied = stateMachine.lastApplied();
        HardState hs = storage.hardState();
        if (applied > hs.commit()) {
            // The commit index is saved lazily; entries the state machine applied were committed.
            HardState raised = new HardState(hs.term(), hs.votedFor(), applied);
            try {
                storage.save(raised, 0, List.of());
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException(("the state machine has applied %d entries, but the raft log doesn't"
                        + " hold them (was the raft directory replaced?): %s").formatted(applied, e.getMessage()), e);
            }
            hs = raised;
        }
        this.durable = hs;
        this.core = new RaftCore(config, storage, new SplittableRandom(), applied);
        this.thread = new Thread(this::run, "raft-" + config.id());
        this.thread.setDaemon(true);
        publishStatus(true);
    }

    /** Starts the transport and the Raft thread. */
    public synchronized void start() throws java.io.IOException {
        if (started) {
            throw new IllegalStateException("already started");
        }
        if (stopRequested) {
            throw new IllegalStateException("closed");
        }
        transport.start(m -> events.offer(new Inbound(m)));
        started = true;
        thread.start();
    }

    /**
     * Proposes a client command for the log.
     *
     * @return completes with the state machine's reply once the command is applied on this node; fails
     *     with {@link NotLeaderException} if this node isn't the leader, or if another leader's entry took
     *     the command's place (it then never takes effect)
     * @throws IllegalArgumentException if the command is empty or longer than {@link #MAX_COMMAND_BYTES}
     */
    public CompletableFuture<byte[]> propose(byte[] command) {
        if (command.length == 0) {
            throw new IllegalArgumentException("an empty command is reserved for the leader's no-op");
        }
        if (command.length > MAX_COMMAND_BYTES) {
            throw new IllegalArgumentException("command is %d bytes; the limit is %d"
                    .formatted(command.length, MAX_COMMAND_BYTES));
        }
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        submit(new Propose(command, future), future);
        return future;
    }

    /**
     * Asks for a linearizable read.
     *
     * @return completes once the state machine reflects every write acknowledged before this call, so
     *     reading it then is linearizable; fails with {@link NotLeaderException} if this node isn't the
     *     leader or stops being it first
     */
    public CompletableFuture<Void> readIndex() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        submit(new Read(future), future);
        return future;
    }

    /** The node's state as of the Raft thread's latest round. */
    public Status status() {
        return status;
    }

    /** Why the server stopped by itself, or null. */
    public Throwable failure() {
        return failure;
    }

    /**
     * Stops the Raft thread, failing every request still waiting. Doesn't close the transport, the
     * storage or the state machine: their owner closes them after this returns.
     */
    @Override
    public void close() {
        stopRequested = true;
        events.offer(new Stop());
        if (started) {
            boolean interrupted = false;
            while (thread.isAlive()) {
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    // Don't interrupt the Raft thread: an interrupt mid-write closes a FileChannel.
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        failQueued(stoppedOrFailed());
        publishStatus(false);
    }

    // ---------------------------------------------------------------- the Raft thread

    private void run() {
        long nextTick = System.nanoTime() + tickNanos;
        try {
            // After a restart the first Ready re-applies committed entries the state machine lost.
            handleReadies();
            while (!stopRequested) {
                long wait = nextTick - System.nanoTime();
                Event event = wait > 0 ? events.poll(wait, TimeUnit.NANOSECONDS) : events.poll();
                // An event taken off the queue is always handled: if the server is stopping, the
                // shutdown below fails it, but only if it is pending or still queued, not dropped here.
                for (int n = 1; event != null; n++) {
                    handle(event);
                    event = n < MAX_EVENTS_PER_ROUND && !stopRequested ? events.poll() : null;
                }
                if (System.nanoTime() - nextTick >= 0) {
                    core.tick();
                    // Time the thread spent stalled is dropped rather than caught up in a burst of
                    // ticks, which could time out an election the moment the thread resumes.
                    nextTick = System.nanoTime() + tickNanos;
                }
                handleReadies();
                failReadsIfNoLongerLeader();
                publishStatus(true);
            }
        } catch (Throwable t) {
            failure = t;
            stopRequested = true;
            LOG.log(System.Logger.Level.ERROR, "raft node " + core.id() + " stopped after a failure", t);
        } finally {
            stopRequested = true;
            Exception cause = failure == null ? stopped() : new IllegalStateException("raft node failed", failure);
            failPending(cause);
            failQueued(cause);
            publishStatus(false);
        }
    }

    private void handle(Event event) {
        switch (event) {
            case Inbound in -> {
                if (in.message().to() == core.id()) {
                    core.step(in.message());
                }
            }
            case Propose p -> {
                if (p.future().isDone()) {
                    return; // The caller gave up while it was queued.
                }
                try {
                    long index = core.propose(p.command());
                    writes.put(index, new PendingWrite(core.term(), p.future(), writes.get(index)));
                } catch (NotLeaderException e) {
                    p.future().completeExceptionally(e);
                }
            }
            case Read r -> {
                if (r.future().isDone()) {
                    return;
                }
                long ctx = nextReadCtx++;
                try {
                    core.readIndex(ctx);
                    reads.put(ctx, r.future());
                    readsTerm = core.term();
                } catch (NotLeaderException e) {
                    r.future().completeExceptionally(e);
                }
            }
            case Stop _ -> stopRequested = true;
        }
    }

    private void handleReadies() throws java.io.IOException {
        while (core.hasReady()) {
            Ready rd = core.ready();
            persist(rd);
            for (RaftMessage m : rd.messages()) {
                transport.send(m);
            }
            for (LogEntry entry : rd.committedEntries()) {
                byte[] reply = stateMachine.apply(entry);
                for (PendingWrite w = writes.remove(entry.index()); w != null; w = w.next()) {
                    if (w.term() == entry.term()) {
                        w.future().complete(reply);
                    } else {
                        w.future().completeExceptionally(new NotLeaderException(core.leader()));
                    }
                }
            }
            for (ReadState rs : rd.readStates()) {
                CompletableFuture<Void> future = reads.remove(rs.ctx());
                if (future != null) {
                    confirmedReads.add(new ConfirmedRead(rs.index(), future));
                }
            }
            long applied = stateMachine.lastApplied();
            while (!confirmedReads.isEmpty() && confirmedReads.peek().index() <= applied) {
                confirmedReads.poll().future().complete(null);
            }
            core.advance(rd);
        }
    }

    /** Saves what must survive a crash: the log, and the term and vote. Not a commit-only change. */
    private void persist(Ready rd) {
        HardState hs = rd.hardState();
        HardState save = hs != null && (hs.term() != durable.term() || hs.votedFor() != durable.votedFor()) ? hs : null;
        if (save == null && rd.truncateFrom() == 0 && rd.entries().isEmpty()) {
            return;
        }
        storage.save(save, rd.truncateFrom(), rd.entries());
        logSaves++;
        if (save != null) {
            durable = save;
        }
    }

    /** The core drops pending reads silently when it loses leadership; their callers learn here. */
    private void failReadsIfNoLongerLeader() {
        if (!reads.isEmpty() && (core.role() != RaftCore.Role.LEADER || core.term() != readsTerm)) {
            NotLeaderException e = new NotLeaderException(core.leader());
            for (CompletableFuture<Void> future : reads.values()) {
                future.completeExceptionally(e);
            }
            reads.clear();
        }
    }

    private void failPending(Exception cause) {
        for (PendingWrite head : writes.values()) {
            for (PendingWrite w = head; w != null; w = w.next()) {
                w.future().completeExceptionally(cause);
            }
        }
        writes.clear();
        for (CompletableFuture<Void> future : reads.values()) {
            future.completeExceptionally(cause);
        }
        reads.clear();
        for (ConfirmedRead r : confirmedReads) {
            r.future().completeExceptionally(cause);
        }
        confirmedReads.clear();
    }

    private void publishStatus(boolean running) {
        RaftCore.Role role = core.role();
        if (role != loggedRole || (role == RaftCore.Role.LEADER && core.term() != loggedTerm)) {
            if (role == RaftCore.Role.LEADER || loggedRole == RaftCore.Role.LEADER) {
                LOG.log(System.Logger.Level.INFO, "raft node {0} is {1} in term {2}", core.id(), role, core.term());
            }
            loggedRole = role;
            loggedTerm = core.term();
        }
        status = new Status(core.id(), role, core.term(), core.leader(), core.commit(), stateMachine.lastApplied(),
                core.lastIndex(), logSaves, running && !stopRequested);
    }

    // ---------------------------------------------------------------- any thread

    private void submit(Event event, CompletableFuture<?> future) {
        if (stopRequested) {
            future.completeExceptionally(stoppedOrFailed());
            return;
        }
        if (!events.offer(event)) {
            future.completeExceptionally(new RejectedExecutionException("raft node overloaded: request queue full"));
            return;
        }
        if (stopRequested) {
            // The Raft thread may have drained the queue for the last time before this event got in.
            failQueued(stoppedOrFailed());
        }
    }

    private void failQueued(Exception cause) {
        List<Event> left = new ArrayList<>();
        events.drainTo(left);
        for (Event event : left) {
            switch (event) {
                case Propose p -> p.future().completeExceptionally(cause);
                case Read r -> r.future().completeExceptionally(cause);
                case Inbound _ -> { }
                case Stop _ -> { }
            }
        }
    }

    private Exception stoppedOrFailed() {
        Throwable f = failure;
        return f == null ? stopped() : new IllegalStateException("raft node failed", f);
    }

    private static IllegalStateException stopped() {
        return new IllegalStateException("raft node stopped");
    }
}
