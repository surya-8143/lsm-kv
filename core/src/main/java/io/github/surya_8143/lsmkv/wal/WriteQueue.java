package io.github.surya_8143.lsmkv.wal;

import io.github.surya_8143.lsmkv.WriteBatch;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Serializes writes and performs <em>group commit</em>, following LevelDB's {@code DBImpl::Write}.
 *
 * <p>Every writer joins a FIFO queue. The writer at the head becomes the <strong>leader</strong>: it
 * takes the batches queued behind it (up to a size cap), merges them into one batch, and, outside the
 * lock, writes it to the log with at most one fsync and applies it to the memtable. Then it marks the
 * whole group done, wakes the members and hands leadership to the next writer in line. A follower
 * whose batch a leader committed just returns.
 *
 * <pre>
 *   queue:  [A]  B  C  D        A leads; B, C and D arrive while A's fsync is in flight
 *   A done:      [B  C  D]      B leads the group {B, C, D}: one log record, one fsync
 * </pre>
 *
 * <p>Why: an fsync takes about a millisecond on an SSD and much longer on a disk, so syncing each
 * write separately caps a store at about a thousand durable writes per second. Writers that arrive
 * during one fsync share the next one, so throughput grows with concurrency. Only one leader runs at
 * a time, so the log and the memtable always have a single writer.
 *
 * <p>Group size: up to 1 MiB, but a leader whose own batch is at most 128 KiB takes at most 128 KiB
 * more, so a small write isn't delayed behind a lot of data. The group is synced if any member asked
 * for a sync.
 *
 * <p>If the commit fails, every member of the group gets the failure; leader and followers are
 * released either way, so the queue never stalls.
 */
public final class WriteQueue {

    /** What a leader does; implemented by the store. */
    public interface Committer {

        /**
         * Called by each leader before its group is formed, without the queue lock: the leader stays
         * at the head of the queue, so no other leader runs meanwhile, while writers that arrive
         * during a stall can still queue up and join the group. The store uses it to make room in the
         * memtable and to stall writes while background work catches up.
         */
        void makeRoomForWrite() throws IOException;

        /**
         * Called by the leader without the queue lock: append {@code group} to the log, sync if
         * {@code sync}, then apply it to the memtable. Calls never overlap.
         */
        void commit(WriteBatch group, boolean sync) throws IOException;
    }

    /** An action run once the queue has drained, as the final step of {@link #close}. */
    @FunctionalInterface
    public interface FinalAction {
        /** Runs the action. */
        void run() throws IOException;
    }

    static final long MAX_GROUP_BYTES = 1024 * 1024;
    static final long SMALL_BATCH_BYTES = 128 * 1024;

    private final Committer committer;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition drained = lock.newCondition();
    private final ArrayDeque<Writer> queue = new ArrayDeque<>();
    private boolean closed;
    private long groupsCommitted;

    /**
     * A queued write and its completion state, guarded by the queue lock. An exclusive slot (see
     * {@link #exclusive}) has no batch and is never grouped with others.
     */
    private static final class Writer {
        final WriteBatch batch;
        final boolean sync;
        final Condition turn;
        boolean done;
        Throwable failure;

        Writer(WriteBatch batch, boolean sync, Condition turn) {
            this.batch = batch;
            this.sync = sync;
            this.turn = turn;
        }

        boolean isExclusive() {
            return batch == null;
        }
    }

    /** Creates a queue whose leaders call {@code committer}. */
    public WriteQueue(Committer committer) {
        this.committer = committer;
    }

    /**
     * Writes {@code batch}, alone or as part of a group, and returns once it has been committed.
     *
     * @param sync whether the batch must be synced before this returns
     * @throws IOException if the commit failed
     * @throws IllegalStateException if the queue has been closed
     */
    public void write(WriteBatch batch, boolean sync) throws IOException {
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("store is closed");
            }
            Writer me = new Writer(batch, sync, lock.newCondition());
            queue.addLast(me);
            while (!me.done && queue.peekFirst() != me) {
                me.turn.awaitUninterruptibly();
            }
            if (me.done) {
                if (me.failure != null) {
                    throw new IOException("group commit failed: " + me.failure.getMessage(), me.failure);
                }
                return;
            }
            lead(me);
        } finally {
            lock.unlock();
        }
    }

    /** Runs a group as its leader. Called and returns with the lock held. */
    private void lead(Writer leader) throws IOException {
        List<Writer> group = List.of(leader);
        Throwable failure = null;
        try {
            lock.unlock();
            try {
                committer.makeRoomForWrite();
            } finally {
                lock.lock();
            }
            group = formGroup(leader);
            WriteBatch merged = leader.batch;
            boolean sync = leader.sync;
            if (group.size() > 1) {
                merged = new WriteBatch();
                for (Writer w : group) {
                    merged.append(w.batch);
                    sync |= w.sync;
                }
            }
            lock.unlock();
            try {
                committer.commit(merged, sync);
            } finally {
                lock.lock();
            }
            groupsCommitted++;
        } catch (IOException | RuntimeException | Error e) {
            failure = e;
        }

        for (Writer member : group) {
            Writer head = queue.pollFirst();
            if (head != member) {
                throw new IllegalStateException("write queue out of order");
            }
            member.done = true;
            member.failure = failure;
            if (member != leader) {
                member.turn.signal();
            }
        }
        if (queue.isEmpty()) {
            drained.signalAll();
        } else {
            queue.peekFirst().turn.signal();
        }
        rethrow(failure);
    }

    private List<Writer> formGroup(Writer leader) {
        long size = leader.batch.approximateSize();
        long limit = size <= SMALL_BATCH_BYTES ? size + SMALL_BATCH_BYTES : MAX_GROUP_BYTES;
        List<Writer> group = new ArrayList<>();
        group.add(leader);
        Iterator<Writer> it = queue.iterator();
        it.next();
        while (it.hasNext()) {
            Writer next = it.next();
            if (next.isExclusive()) {
                break;
            }
            size += next.batch.approximateSize();
            if (size > limit) {
                break;
            }
            group.add(next);
        }
        return group;
    }

    private static void rethrow(Throwable failure) throws IOException {
        switch (failure) {
            case null -> { }
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IllegalStateException(failure);
        }
    }

    /**
     * Runs {@code action} with the queue lock held, after every write queued before it and before
     * every write queued after it, so it never overlaps a commit. The store uses it for maintenance
     * such as forcing a flush.
     *
     * @throws IllegalStateException if the queue has been closed
     */
    public void exclusive(FinalAction action) throws IOException {
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("store is closed");
            }
            Writer me = new Writer(null, false, lock.newCondition());
            queue.addLast(me);
            while (queue.peekFirst() != me) {
                me.turn.awaitUninterruptibly();
            }
            Throwable failure = null;
            try {
                action.run();
            } catch (IOException | RuntimeException | Error e) {
                failure = e;
            }
            queue.pollFirst();
            me.done = true;
            if (queue.isEmpty()) {
                drained.signalAll();
            } else {
                queue.peekFirst().turn.signal();
            }
            rethrow(failure);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Rejects new writes, waits until every queued write has been committed, then runs
     * {@code finalAction} with the queue lock held, so no write can overlap it. Idempotent: later
     * calls return immediately.
     */
    public void close(FinalAction finalAction) throws IOException {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            while (!queue.isEmpty()) {
                drained.awaitUninterruptibly();
            }
            finalAction.run();
        } finally {
            lock.unlock();
        }
    }

    /** Returns how many groups have been committed successfully. */
    public long groupsCommitted() {
        lock.lock();
        try {
            return groupsCommitted;
        } finally {
            lock.unlock();
        }
    }

    /** Returns the number of writers in the queue, the active leader included. For tests. */
    int queuedForTesting() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }
}
