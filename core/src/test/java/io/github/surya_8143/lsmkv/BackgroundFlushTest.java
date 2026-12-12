package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.TableGateEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Memtables are flushed by the background thread while writers carry on. */
class BackgroundFlushTest {

    @TempDir
    Path dir;

    private final TableGateEnv env = new TableGateEnv();
    /** About flushes only: compaction never triggers (CompactionTest covers it, stalls included). */
    private final Options options = Options.forTesting().toBuilder().env(env).syncPolicy(SyncPolicy.NONE)
            .l0CompactionTrigger(1_000).l0SlowdownTrigger(1_000).l0StopTrigger(1_000).build();

    @AfterEach
    void openTheGate() {
        env.openGate();
    }

    @Test
    void writesCarryOnWhileTheFlushRunsAndStallOnlyWhenTheNextMemtableFills() throws Exception {
        try (LsmStore store = LsmStore.open(dir, options)) {
            env.closeGate();
            AtomicInteger written = new AtomicInteger();
            // The put that rotated: with SyncPolicy.NONE the log is synced only when it is rotated.
            // Recorded by the writer itself; a warm writer fills a 4 KiB memtable faster than the test
            // thread can notice the flush starting.
            AtomicInteger firstIntoNewMemtable = new AtomicInteger(-1);
            AtomicReference<Throwable> writerFailure = new AtomicReference<>();
            Thread writer = Thread.ofPlatform().start(() -> {
                try {
                    for (int i = 0; i < 300; i++) {
                        store.put(key(i), value(i));
                        written.incrementAndGet();
                        if (store.stats().walSyncs() > 0) {
                            firstIntoNewMemtable.compareAndSet(-1, i);
                        }
                    }
                } catch (Throwable t) {
                    writerFailure.set(t);
                }
            });

            try {
                waitFor(() -> env.waitingAtGate() == 1);
                // The only writer is always the leader, and the flush is parked at the gate holding no
                // lock, so WAITING means the writer is stalled on the flush.
                waitFor(() -> writer.getState() == Thread.State.WAITING);
                int whileStalled = written.get();
                assertThat(firstIntoNewMemtable.get()).as("rotated").isNotNegative();
                assertThat(whileStalled).as("writes continued into the new memtable")
                        .isGreaterThan(firstIntoNewMemtable.get() + 1);
                assertThat(whileStalled).isLessThan(300);
                assertThat(store.get(key(0))).as("the memtable being flushed is still readable").isEqualTo(value(0));
                assertThat(store.stats().getsFromImmutable()).isEqualTo(1);
                assertThat(store.versionForTesting().files(0)).as("nothing installed yet").isEmpty();
            } finally {
                env.openGate();
            }
            writer.join(30_000);
            assertThat(writerFailure.get()).isNull();
            assertThat(written.get()).isEqualTo(300);
            store.awaitBackgroundIdleForTesting();

            Stats stats = store.stats();
            assertThat(stats.memtableStalls()).isPositive();
            assertThat(stats.stallNanos()).isPositive();
            assertThat(stats.flushes()).isEqualTo(store.versionForTesting().files(0).size()).isGreaterThan(5);
            for (int i = 0; i < 300; i++) {
                assertThat(store.get(key(i))).as("key %d", i).isEqualTo(value(i));
            }
        }
    }

    @Test
    void closeFinishesTheFlushInProgressAndThenFlushesTheMemtable() throws Exception {
        LsmStore store = LsmStore.open(dir, options);
        env.closeGate();
        int n = 0;
        // With SyncPolicy.NONE the log is synced only when it is rotated: that marks the first rotation.
        while (store.stats().walSyncs() == 0) {
            store.put(key(n), value(n));
            n++;
        }
        for (int i = 0; i < 5; i++, n++) {
            store.put(key(n), value(n));
        }
        waitFor(() -> env.waitingAtGate() == 1);
        AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        Thread closer = Thread.ofPlatform().start(() -> {
            try {
                store.close();
            } catch (Throwable t) {
                closeFailure.set(t);
            }
        });
        waitFor(() -> closer.getState() == Thread.State.WAITING);
        assertThat(closer.isAlive()).as("close waits for the flush in progress").isTrue();

        env.openGate();
        closer.join(30_000);
        assertThat(closeFailure.get()).isNull();
        assertThat(store.openTablesForTesting()).isZero();

        try (LsmStore reopened = LsmStore.open(dir, options)) {
            assertThat(reopened.versionForTesting().files(0)).as("the pending flush and the final one").hasSize(2);
            for (int i = 0; i < n; i++) {
                assertThat(reopened.get(key(i))).as("key %d", i).isEqualTo(value(i));
            }
        }
    }

    static byte[] key(int i) {
        return utf8("key%04d".formatted(i));
    }

    static byte[] value(int i) {
        return utf8("value-%d-".formatted(i).repeat(10));
    }

    static void waitFor(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not reached within 30 s");
            }
            Thread.sleep(1);
        }
    }
}
