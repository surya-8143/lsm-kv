package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Many threads writing durably at once: every acknowledged write survives a power loss, each
 * thread's writes keep their order, and group commit needs far fewer fsyncs than writes.
 */
class GroupCommitTest {

    private static final int THREADS = 16;
    private static final int WRITES_PER_THREAD = 2_000;

    @TempDir
    Path dir;

    @Test
    void concurrentDurableWritesShareFsyncsAndSurvivePowerLoss() throws Exception {
        FaultInjectionEnv env = new FaultInjectionEnv(true);
        // A memtable big enough to hold everything: this test is about the log, not about flushing.
        Options options = Options.forTesting().toBuilder().memtableSize(64L << 20)
                .syncPolicy(SyncPolicy.EVERY_WRITE).env(env).build();
        LsmStore store = LsmStore.open(dir, options);

        try (ExecutorService pool = Executors.newFixedThreadPool(THREADS)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < THREADS; t++) {
                int thread = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < WRITES_PER_THREAD; i++) {
                        // One batch: a unique key plus the thread's counter, overwritten every time.
                        store.write(new WriteBatch()
                                .put(utf8("t%02d-%05d".formatted(thread, i)), utf8(Integer.toString(i)))
                                .put(utf8("t%02d-counter".formatted(thread)), utf8(Integer.toString(i))));
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get(5, TimeUnit.MINUTES);
            }
        }

        long writes = (long) THREADS * WRITES_PER_THREAD;
        long walSyncs = store.stats().walSyncs();
        long records = store.stats().walRecords();
        System.out.printf("GroupCommitTest: %d writes, %d log records, %d log fsyncs (%.1f writes per fsync)%n",
                writes, records, walSyncs, (double) writes / walSyncs);
        assertThat(records).as("every log record of an EveryWrite store is synced").isEqualTo(walSyncs);
        // The env counts every file's fsyncs (log, MANIFEST, tables); all of them together stay below one per write.
        assertThat(env.syncCount()).as("group commit shares fsyncs").isLessThan(writes);

        env.simulatePowerLoss();
        try {
            store.close();
        } catch (java.io.IOException expected) {
            // The store's handles died with the power.
        }

        try (LsmStore recovered = LsmStore.open(dir, options)) {
            for (int t = 0; t < THREADS; t++) {
                for (int i = 0; i < WRITES_PER_THREAD; i++) {
                    assertThat(recovered.get(utf8("t%02d-%05d".formatted(t, i))))
                            .as("thread %d write %d", t, i).isEqualTo(utf8(Integer.toString(i)));
                }
                // If any thread's writes had been reordered, an older counter could have won.
                assertThat(Bytes.string(recovered.get(utf8("t%02d-counter".formatted(t)))))
                        .as("thread %d counter", t).isEqualTo(Integer.toString(WRITES_PER_THREAD - 1));
            }
        }
    }
}
