package io.github.surya_8143.lsmkv.wal;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class WriteQueueTest {

    private final ExecutorService pool = Executors.newCachedThreadPool();

    @AfterEach
    void shutdown() {
        pool.shutdownNow();
    }

    @Test
    void aLoneWriterCommitsItsOwnBatch() throws IOException {
        RecordingCommitter committer = new RecordingCommitter();
        WriteQueue queue = new WriteQueue(committer);
        queue.write(batch("a"), false);
        queue.write(batch("b"), true);
        assertThat(committer.commits).containsExactly("[a] sync=false", "[b] sync=true");
        assertThat(committer.makeRoomCalls.get()).isEqualTo(2);
        assertThat(queue.groupsCommitted()).isEqualTo(2);
    }

    @Test
    void writersQueuedBehindTheLeaderAreCommittedAsOneGroupInArrivalOrder() throws Exception {
        RecordingCommitter committer = new RecordingCommitter();
        committer.blockFirstCommit();
        WriteQueue queue = new WriteQueue(committer);

        Future<?> leader = writeAsync(queue, batch("a"), false);
        waitFor(() -> committer.commitsStarted.get() == 1);
        List<Future<?>> followers = new ArrayList<>();
        followers.add(writeAsync(queue, batch("b"), false));
        waitFor(() -> queue.queuedForTesting() == 2);
        followers.add(writeAsync(queue, batch("c"), true));
        waitFor(() -> queue.queuedForTesting() == 3);
        followers.add(writeAsync(queue, batch("d"), false));
        waitFor(() -> queue.queuedForTesting() == 4);

        committer.releaseFirstCommit();
        leader.get(10, TimeUnit.SECONDS);
        for (Future<?> f : followers) {
            f.get(10, TimeUnit.SECONDS);
        }
        // One sync covers b, c and d because c asked for one.
        assertThat(committer.commits).containsExactly("[a] sync=false", "[b, c, d] sync=true");
        assertThat(queue.groupsCommitted()).isEqualTo(2);
    }

    @Test
    void writersArrivingWhileTheLeaderStallsJoinItsGroup() throws Exception {
        CountDownLatch stalled = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingCommitter committer = new RecordingCommitter() {
            @Override
            public void makeRoomForWrite() throws IOException {
                super.makeRoomForWrite();
                if (makeRoomCalls.get() == 1) {
                    stalled.countDown();
                    try {
                        release.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        throw new IOException(e);
                    }
                }
            }
        };
        WriteQueue queue = new WriteQueue(committer);

        Future<?> leader = writeAsync(queue, batch("a"), false);
        assertThat(stalled.await(10, TimeUnit.SECONDS)).isTrue();
        Future<?> b = writeAsync(queue, batch("b"), false);
        waitFor(() -> queue.queuedForTesting() == 2);
        Future<?> c = writeAsync(queue, batch("c"), false);
        waitFor(() -> queue.queuedForTesting() == 3);

        release.countDown();
        leader.get(10, TimeUnit.SECONDS);
        b.get(10, TimeUnit.SECONDS);
        c.get(10, TimeUnit.SECONDS);
        assertThat(committer.commits).containsExactly("[a, b, c] sync=false");
        assertThat(committer.makeRoomCalls.get()).as("only the leader makes room").isEqualTo(1);
    }

    @Test
    void aGroupStopsAtOneMebibyte() throws Exception {
        assertThat(groupsFor(300 * 1024)).as("3 x 300 KiB fit under 1 MiB").containsExactly("[a]", "[b, c, d]");
        assertThat(groupsFor(600 * 1024)).as("2 x 600 KiB don't").containsExactly("[a]", "[b]", "[c]", "[d]");
    }

    @Test
    void aSmallLeaderOnlyTakes128KiBMore() throws Exception {
        // LevelDB's rule: don't make a small write wait behind a lot of data.
        RecordingCommitter committer = new RecordingCommitter();
        committer.blockFirstCommit();
        WriteQueue queue = new WriteQueue(committer);
        Future<?> first = writeAsync(queue, batch("a"), false);
        waitFor(() -> committer.commitsStarted.get() == 1);
        List<Future<?>> rest = new ArrayList<>();
        int[] sizes = {10 * 1024, 100 * 1024, 100 * 1024};
        String[] names = {"b", "c", "d"};
        for (int i = 0; i < 3; i++) {
            rest.add(writeAsync(queue, sized(names[i], sizes[i]), false));
            int expected = i + 2;
            waitFor(() -> queue.queuedForTesting() == expected);
        }
        committer.releaseFirstCommit();
        first.get(10, TimeUnit.SECONDS);
        for (Future<?> f : rest) {
            f.get(10, TimeUnit.SECONDS);
        }
        assertThat(committer.groupNames()).containsExactly("[a]", "[b, c]", "[d]");
    }

    @Test
    void aFailedCommitFailsTheWholeGroupAndLaterWritersStillProceed() throws Exception {
        RecordingCommitter committer = new RecordingCommitter();
        committer.blockFirstCommit();
        committer.failCommitNumber = 2;
        WriteQueue queue = new WriteQueue(committer);

        Future<?> leader = writeAsync(queue, batch("a"), false);
        waitFor(() -> committer.commitsStarted.get() == 1);
        Future<?> b = writeAsync(queue, batch("b"), false);
        waitFor(() -> queue.queuedForTesting() == 2);
        Future<?> c = writeAsync(queue, batch("c"), false);
        waitFor(() -> queue.queuedForTesting() == 3);
        committer.releaseFirstCommit();

        leader.get(10, TimeUnit.SECONDS);
        for (Future<?> follower : List.of(b, c)) {
            assertThatThrownBy(() -> follower.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IOException.class)
                    .hasRootCauseMessage("injected commit failure");
        }
        queue.write(batch("e"), false);
        assertThat(committer.commits).containsExactly("[a] sync=false", "[e] sync=false");
    }

    @Test
    void aFailureBeforeGroupingFailsOnlyTheLeader() throws IOException {
        RecordingCommitter committer = new RecordingCommitter();
        committer.failNextMakeRoom = true;
        WriteQueue queue = new WriteQueue(committer);
        assertThatThrownBy(() -> queue.write(batch("a"), false)).hasMessage("injected makeRoom failure");
        queue.write(batch("b"), false);
        assertThat(committer.commits).containsExactly("[b] sync=false");
    }

    @Test
    void anExclusiveActionRunsBetweenGroupsAndIsNeverMerged() throws Exception {
        RecordingCommitter committer = new RecordingCommitter();
        committer.blockFirstCommit();
        WriteQueue queue = new WriteQueue(committer);
        Future<?> a = writeAsync(queue, batch("a"), false);
        waitFor(() -> committer.commitsStarted.get() == 1);
        Future<?> b = writeAsync(queue, batch("b"), false);
        waitFor(() -> queue.queuedForTesting() == 2);
        Future<?> action = pool.submit(() -> {
            queue.exclusive(() -> committer.commits.add("exclusive after " + committer.commits.size()));
            return null;
        });
        waitFor(() -> queue.queuedForTesting() == 3);
        Future<?> c = writeAsync(queue, batch("c"), false);
        waitFor(() -> queue.queuedForTesting() == 4);

        committer.releaseFirstCommit();
        for (Future<?> f : List.of(a, b, action, c)) {
            f.get(10, TimeUnit.SECONDS);
        }
        assertThat(committer.commits).containsExactly("[a] sync=false", "[b] sync=false",
                "exclusive after 2", "[c] sync=false");
    }

    @Test
    void closeWaitsForQueuedWritesThenRejectsNewOnes() throws Exception {
        RecordingCommitter committer = new RecordingCommitter();
        committer.blockFirstCommit();
        WriteQueue queue = new WriteQueue(committer);
        Future<?> a = writeAsync(queue, batch("a"), false);
        waitFor(() -> committer.commitsStarted.get() == 1);
        Future<?> b = writeAsync(queue, batch("b"), false);
        waitFor(() -> queue.queuedForTesting() == 2);

        List<String> finalActions = Collections.synchronizedList(new ArrayList<>());
        Future<?> closing = pool.submit(() -> {
            queue.close(() -> finalActions.add("closed after " + committer.commits.size() + " commits"));
            return null;
        });
        Thread.sleep(50);
        assertThat(closing.isDone()).as("close waits for queued writers").isFalse();

        committer.releaseFirstCommit();
        closing.get(10, TimeUnit.SECONDS);
        a.get(10, TimeUnit.SECONDS);
        b.get(10, TimeUnit.SECONDS);
        assertThat(finalActions).containsExactly("closed after 2 commits");
        assertThatThrownBy(() -> queue.write(batch("c"), false)).isInstanceOf(IllegalStateException.class);
        queue.close(() -> finalActions.add("again"));
        assertThat(finalActions).as("close is idempotent").hasSize(1);
    }

    @Test
    void manyThreadsEachWriteExactlyOnceInOrderWithOneCommitterAtATime() throws Exception {
        int threads = 16;
        int perThread = 500;
        RecordingCommitter committer = new RecordingCommitter();
        WriteQueue queue = new WriteQueue(committer);
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            int id = t;
            futures.add(pool.submit(() -> {
                for (int i = 0; i < perThread; i++) {
                    queue.write(batch("t%02d-%04d".formatted(id, i)), i % 7 == 0);
                }
                return null;
            }));
        }
        for (Future<?> f : futures) {
            f.get(1, TimeUnit.MINUTES);
        }

        List<String> applied = committer.appliedKeys();
        assertThat(applied).hasSize(threads * perThread).doesNotHaveDuplicates();
        for (int t = 0; t < threads; t++) {
            String prefix = "t%02d-".formatted(t);
            List<String> mine = applied.stream().filter(k -> k.startsWith(prefix)).toList();
            assertThat(mine).as("thread %d order", t).isSorted();
        }
        assertThat(committer.maxConcurrentCommits.get()).isEqualTo(1);
        assertThat(queue.groupsCommitted()).isLessThanOrEqualTo(threads * perThread);
    }

    private List<String> groupsFor(int followerBytes) throws Exception {
        RecordingCommitter committer = new RecordingCommitter();
        committer.blockFirstCommit();
        WriteQueue queue = new WriteQueue(committer);
        Future<?> first = writeAsync(queue, batch("a"), false);
        waitFor(() -> committer.commitsStarted.get() == 1);
        List<Future<?>> rest = new ArrayList<>();
        for (String name : List.of("b", "c", "d")) {
            rest.add(writeAsync(queue, sized(name, followerBytes), false));
            int expected = rest.size() + 1;
            waitFor(() -> queue.queuedForTesting() == expected);
        }
        committer.releaseFirstCommit();
        first.get(10, TimeUnit.SECONDS);
        for (Future<?> f : rest) {
            f.get(10, TimeUnit.SECONDS);
        }
        return committer.groupNames();
    }

    private Future<?> writeAsync(WriteQueue queue, WriteBatch batch, boolean sync) {
        return pool.submit(() -> {
            queue.write(batch, sync);
            return null;
        });
    }

    private static WriteBatch batch(String key) {
        return new WriteBatch().put(utf8(key), Bytes.EMPTY);
    }

    private static WriteBatch sized(String key, int valueBytes) {
        return new WriteBatch().put(utf8(key), new byte[valueBytes]);
    }

    private static void waitFor(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not reached within 10 s");
            }
            Thread.sleep(1);
        }
    }

    /** Records each group's keys and sync flag; can block the first commit and fail a chosen one. */
    private static class RecordingCommitter implements WriteQueue.Committer {
        final List<String> commits = Collections.synchronizedList(new ArrayList<>());
        final List<List<String>> groups = Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger commitsStarted = new AtomicInteger();
        final AtomicInteger makeRoomCalls = new AtomicInteger();
        final AtomicInteger concurrentCommits = new AtomicInteger();
        final AtomicInteger maxConcurrentCommits = new AtomicInteger();
        private CountDownLatch gate;
        int failCommitNumber = -1;
        boolean failNextMakeRoom;

        void blockFirstCommit() {
            gate = new CountDownLatch(1);
        }

        void releaseFirstCommit() {
            gate.countDown();
        }

        @Override
        public void makeRoomForWrite() throws IOException {
            makeRoomCalls.incrementAndGet();
            if (failNextMakeRoom) {
                failNextMakeRoom = false;
                throw new IOException("injected makeRoom failure");
            }
        }

        @Override
        public void commit(WriteBatch group, boolean sync) throws IOException {
            int number = commitsStarted.incrementAndGet();
            maxConcurrentCommits.accumulateAndGet(concurrentCommits.incrementAndGet(), Math::max);
            try {
                if (number == 1 && gate != null) {
                    gate.await(10, TimeUnit.SECONDS);
                }
                if (number == failCommitNumber) {
                    throw new IOException("injected commit failure");
                }
                List<String> keys = new ArrayList<>();
                group.forEach(new WriteBatch.Handler() {
                    @Override
                    public void put(byte[] key, byte[] value) {
                        keys.add(Bytes.string(key));
                    }

                    @Override
                    public void delete(byte[] key) {
                        keys.add(Bytes.string(key));
                    }
                });
                groups.add(keys);
                commits.add(keys + " sync=" + sync);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            } finally {
                concurrentCommits.decrementAndGet();
            }
        }

        List<String> groupNames() {
            return groups.stream().map(Object::toString).toList();
        }

        List<String> appliedKeys() {
            return groups.stream().flatMap(List::stream).toList();
        }
    }
}
