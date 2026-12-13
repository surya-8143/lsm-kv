package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.env.WritableFile;
import io.github.surya_8143.lsmkv.testkit.ForwardingEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Closing a store while its periodic syncer is in the middle of an fsync.
 *
 * <p>The syncer used to be stopped with {@link Thread#interrupt()}. An interrupt that reaches a thread
 * inside (or just before) {@code FileChannel.force} closes the channel and throws
 * {@code ClosedByInterruptException}, so the store recorded a background error and {@code close}
 * then skipped its final log sync and memtable flush: the promise that close makes acknowledged
 * writes durable was broken whenever close raced the syncer.
 */
class PeriodicSyncCloseTest {

    private static final String SYNCER = "lsmkv-wal-sync";

    @TempDir
    Path dir;

    @Test
    void closeWhileTheSyncerIsInsideAnFsyncStillSyncsAndFlushes() throws Exception {
        AtomicBoolean armed = new AtomicBoolean();
        CountDownLatch syncerInSync = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ForwardingEnv env = new ForwardingEnv() {
            @Override
            public WritableFile newWritableFile(Path path) throws IOException {
                WritableFile file = super.newWritableFile(path);
                return path.getFileName().toString().endsWith(".log")
                        ? holdingSyncs(file, armed, syncerInSync, release) : file;
            }
        };
        Options options = Options.defaults().toBuilder().env(env).syncPolicy(SyncPolicy.periodic(Duration.ofMillis(20))).build();
        LsmStore store = LsmStore.open(dir, options);
        for (int i = 0; i < 100; i++) {
            store.put(key(i), key(i));
        }
        // Only now: the held fsync keeps the log lock, which writers need too.
        armed.set(true);
        assertThat(syncerInSync.await(30, TimeUnit.SECONDS)).as("the syncer reached an fsync").isTrue();

        AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        Thread closer = Thread.ofPlatform().start(() -> {
            try {
                store.close();
            } catch (Throwable t) {
                closeFailure.set(t);
            }
        });
        // Let close() stop the syncer (formerly: interrupt it) and start waiting for it.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (closer.getState() != Thread.State.WAITING && closer.isAlive() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        release.countDown();
        closer.join(TimeUnit.SECONDS.toMillis(30));

        assertThat(closer.isAlive()).isFalse();
        assertThat(closeFailure.get()).isNull();
        assertThat(store.stats().backgroundError()).as("background error after close").isNull();
        try (Stream<Path> files = Files.list(dir)) {
            assertThat(files.map(p -> p.getFileName().toString())).as("close flushed the memtable")
                    .anyMatch(name -> name.endsWith(".sst"));
        }
        try (LsmStore reopened = LsmStore.open(dir, Options.defaults())) {
            for (int i = 0; i < 100; i++) {
                assertThat(reopened.get(key(i))).isEqualTo(key(i));
            }
        }
    }

    /**
     * Wraps a log file so the syncer's first fsync once {@code armed} waits for {@code release}, keeping
     * any interrupt it receives meanwhile for the real fsync.
     */
    private static WritableFile holdingSyncs(WritableFile file, AtomicBoolean armed, CountDownLatch syncerInSync,
                                             CountDownLatch release) {
        return new WritableFile() {
            @Override
            public void append(byte[] data, int offset, int length) throws IOException {
                file.append(data, offset, length);
            }

            @Override
            public void sync() throws IOException {
                if (armed.get() && Thread.currentThread().getName().equals(SYNCER) && syncerInSync.getCount() > 0) {
                    syncerInSync.countDown();
                    boolean interrupted = false;
                    while (true) {
                        try {
                            release.await();
                            break;
                        } catch (InterruptedException e) {
                            interrupted = true;
                        }
                    }
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                file.sync();
            }

            @Override
            public long size() {
                return file.size();
            }

            @Override
            public void close() throws IOException {
                file.close();
            }
        };
    }

    private static byte[] key(int i) {
        return ("key" + i).getBytes(StandardCharsets.US_ASCII);
    }
}
