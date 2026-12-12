package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.InvariantChecker;
import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Writers, readers and scanners on one store while it flushes and compacts in the background.
 *
 * <ul>
 *   <li>8 writers, each owning {@value #KEYS_PER_WRITER} keys, write ever-increasing counters to
 *       them.</li>
 *   <li>8 readers {@code get} random keys: a key's value never goes backwards, and once a key exists
 *       it never disappears.</li>
 *   <li>2 scanners run full scans: keys come strictly in order (so no duplicates), and between one
 *       scan and the next no key's value goes backwards or disappears.</li>
 *   <li>At the end the store is closed, reopened and compared with the writers' final counters.</li>
 *   <li>Throughout, an {@link InvariantChecker} checks every MANIFEST the store commits.</li>
 * </ul>
 *
 * The memtable and tables are tiny, so the run crosses hundreds of rotations, flushes and
 * compactions. {@link #smoke} runs 10 seconds per compaction style in every build; {@link #stress}
 * runs {@code lsmkv.stress.seconds} per style (300 in the nightly {@code stress} profile, 10 minutes for both).
 */
class ConcurrencyStressTest {

    private static final int WRITERS = 8;
    private static final int READERS = 8;
    private static final int SCANNERS = 2;
    private static final int KEYS_PER_WRITER = 128;
    private static final int KEYS = WRITERS * KEYS_PER_WRITER;
    private static final int VALUE_PADDING = 56;

    @TempDir
    Path dir;

    @ParameterizedTest
    @EnumSource(CompactionStyle.class)
    void smoke(CompactionStyle style) throws Exception {
        run(style, Duration.ofSeconds(10));
    }

    @ParameterizedTest
    @EnumSource(CompactionStyle.class)
    @Tag("stress")
    void stress(CompactionStyle style) throws Exception {
        run(style, Duration.ofSeconds(Long.getLong("lsmkv.stress.seconds", 10)));
    }

    private void run(CompactionStyle style, Duration duration) throws Exception {
        InvariantChecker checker = new InvariantChecker(NoSyncEnv.INSTANCE);
        Options options = Options.forTesting().toBuilder()
                .syncPolicy(SyncPolicy.NONE)
                .env(checker)
                .compactionStyle(style)
                .memtableSize(16 * 1024)
                .targetFileSize(16 * 1024)
                .level1MaxBytes(64 * 1024)
                .levelMultiplier(4)
                .build();
        // Written only by key k's writer: the last counter it wrote (0 = never written).
        AtomicLongArray written = new AtomicLongArray(KEYS);
        long deadline = System.nanoTime() + duration.toNanos();

        try (LsmStore store = LsmStore.open(dir, options)) {
            List<Callable<Long>> tasks = new ArrayList<>();
            for (int w = 0; w < WRITERS; w++) {
                int first = w * KEYS_PER_WRITER;
                SplittableRandom random = new SplittableRandom(w);
                tasks.add(() -> {
                    long puts = 0;
                    while (System.nanoTime() < deadline) {
                        int k = first + random.nextInt(KEYS_PER_WRITER);
                        long next = written.get(k) + 1;
                        store.put(key(k), value(next));
                        written.set(k, next);
                        puts++;
                    }
                    return puts;
                });
            }
            for (int r = 0; r < READERS; r++) {
                SplittableRandom random = new SplittableRandom(100 + r);
                tasks.add(() -> {
                    long[] lastSeen = new long[KEYS];
                    long gets = 0;
                    while (System.nanoTime() < deadline) {
                        int k = random.nextInt(KEYS);
                        long floor = written.get(k);
                        byte[] value = store.get(key(k));
                        long seen = value == null ? 0 : counter(value);
                        assertThat(seen).as("get(%d) went backwards", k).isGreaterThanOrEqualTo(lastSeen[k]);
                        assertThat(seen).as("get(%d) missed a completed write", k).isGreaterThanOrEqualTo(floor);
                        lastSeen[k] = seen;
                        gets++;
                    }
                    return gets;
                });
            }
            for (int s = 0; s < SCANNERS; s++) {
                tasks.add(() -> {
                    long[] lastSeen = new long[KEYS];
                    long scans = 0;
                    while (System.nanoTime() < deadline) {
                        long[] floor = new long[KEYS];
                        for (int k = 0; k < KEYS; k++) {
                            floor[k] = written.get(k);
                        }
                        long[] seen = new long[KEYS];
                        byte[] previous = null;
                        try (KvIterator scan = store.scan(null, null)) {
                            while (scan.hasNext()) {
                                KvEntry entry = scan.next();
                                if (previous != null) {
                                    assertThat(Bytes.compare(previous, entry.key())).as("scan out of order").isNegative();
                                }
                                previous = entry.key();
                                seen[index(entry.key())] = counter(entry.value());
                            }
                        }
                        for (int k = 0; k < KEYS; k++) {
                            assertThat(seen[k]).as("scan value of %d went backwards", k).isGreaterThanOrEqualTo(lastSeen[k]);
                            assertThat(seen[k]).as("scan missed a completed write of %d", k).isGreaterThanOrEqualTo(floor[k]);
                        }
                        lastSeen = seen;
                        scans++;
                    }
                    return scans;
                });
            }
            ExecutorService pool = Executors.newFixedThreadPool(tasks.size());
            try {
                List<Future<Long>> futures = new ArrayList<>();
                for (Callable<Long> task : tasks) {
                    futures.add(pool.submit(task));
                }
                long timeout = duration.toSeconds() + 60;
                for (Future<Long> future : futures) {
                    assertThat(future.get(timeout, TimeUnit.SECONDS)).isPositive();
                }
            } finally {
                pool.shutdownNow();
            }
            assertThat(store.stats().backgroundError()).isNull();
            assertThat(store.stats().flushes()).as("rotations during the run").isGreaterThan(10);
            assertThat(store.stats().compactions()).isPositive();
            assertFinalState(store, written);
        }

        try (LsmStore reopened = LsmStore.open(dir, options)) {
            assertFinalState(reopened, written);
        }
        assertThat(checker.manifestsChecked()).isGreaterThan(10);
        checker.assertClean();
    }

    private static void assertFinalState(LsmStore store, AtomicLongArray written) throws IOException {
        for (int k = 0; k < KEYS; k++) {
            byte[] value = store.get(key(k));
            assertThat(value == null ? 0 : counter(value)).as("final value of %d", k).isEqualTo(written.get(k));
        }
        int present = 0;
        try (KvIterator scan = store.scan(null, null)) {
            while (scan.hasNext()) {
                KvEntry entry = scan.next();
                assertThat(counter(entry.value())).isEqualTo(written.get(index(entry.key())));
                present++;
            }
        }
        int expected = 0;
        for (int k = 0; k < KEYS; k++) {
            if (written.get(k) > 0) {
                expected++;
            }
        }
        assertThat(present).isEqualTo(expected);
    }

    private static byte[] key(int k) {
        return Bytes.utf8("key%05d".formatted(k));
    }

    private static int index(byte[] key) {
        return Integer.parseInt(Bytes.string(key).substring(3));
    }

    private static byte[] value(long counter) {
        return ByteBuffer.allocate(8 + VALUE_PADDING).putLong(counter).array();
    }

    private static long counter(byte[] value) {
        assertThat(value).hasSize(8 + VALUE_PADDING);
        return ByteBuffer.wrap(value).getLong();
    }
}
