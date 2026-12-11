package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Durability through the write-ahead log: what survives close, crash and reopen, and what recovery
 * rejects. A clean close flushes the memtable and deletes the log, so tests that need a log to
 * tamper with first "crash" the store: a simulated power loss with every write already synced,
 * which keeps exactly what a {@code kill -9} would.
 */
class LsmStoreRecoveryTest {

    @TempDir
    Path dir;

    private final FaultInjectionEnv env = new FaultInjectionEnv(true);
    private final Options options = Options.forTesting().toBuilder().env(env).build();

    @Test
    void dataSurvivesCloseAndReopen() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("a"), utf8("1"));
            store.put(utf8("b"), utf8("2"));
            store.write(new WriteBatch().put(utf8("c"), utf8("3")).delete(utf8("a")));
        }
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(store.get(utf8("a"))).isNull();
            assertThat(store.get(utf8("b"))).isEqualTo(utf8("2"));
            assertThat(store.get(utf8("c"))).isEqualTo(utf8("3"));
        }
    }

    @Test
    void dataSurvivesACrashThroughLogReplay() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        store.put(utf8("k"), utf8("v1"));
        store.put(utf8("gone"), utf8("x"));
        crash(store);
        store = LsmStore.open(dir, options);
        store.put(utf8("k"), utf8("v2"));
        store.delete(utf8("gone"));
        crash(store);
        try (LsmStore reopened = LsmStore.open(dir, options)) {
            assertThat(reopened.get(utf8("k"))).as("the later session wins").isEqualTo(utf8("v2"));
            assertThat(reopened.get(utf8("gone"))).isNull();
        }
        assertThat(files(".log")).as("replayed logs are flushed and deleted; one current log").hasSize(1);
    }

    @Test
    void aTornTailInTheNewestLogIsDropped() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        for (int i = 0; i < 10; i++) {
            store.put(utf8("k" + i), utf8("v" + i));
        }
        crash(store);
        byte[] frame = FramedRecord.encode(new WriteBatch().put(utf8("torn"), new byte[100]).encode());
        Files.write(FileNames.logFile(dir, 1), Arrays.copyOf(frame, frame.length / 2), StandardOpenOption.APPEND);

        try (LsmStore reopened = LsmStore.open(dir, options)) {
            for (int i = 0; i < 10; i++) {
                assertThat(reopened.get(utf8("k" + i))).isEqualTo(utf8("v" + i));
            }
            assertThat(reopened.get(utf8("torn"))).isNull();
        }
        try (LsmStore again = LsmStore.open(dir, options)) {
            assertThat(again.get(utf8("k9"))).as("recovery is repeatable").isEqualTo(utf8("v9"));
        }
    }

    @Test
    void aDamagedRecordFollowedByValidOnesIsCorruptionUnlessChecksAreLenient() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        for (int i = 0; i < 5; i++) {
            store.put(utf8("k" + i), utf8("v" + i));
        }
        crash(store);
        flipByte(FileNames.logFile(dir, 1), 2);
        assertThatThrownBy(() -> LsmStore.open(dir, options))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("000001.log");

        // Lenient: lose only the damaged record (k0), never the valid ones after it.
        try (LsmStore lenient = LsmStore.open(dir, options.toBuilder().paranoidChecks(false).build())) {
            assertThat(lenient.get(utf8("k0"))).isNull();
            for (int i = 1; i < 5; i++) {
                assertThat(lenient.get(utf8("k" + i))).isEqualTo(utf8("v" + i));
            }
        }
    }

    @Test
    void aTornTailInAnOlderLogIsCorruption() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        store.put(utf8("k"), utf8("v"));
        crash(store);
        Files.write(FileNames.logFile(dir, 1), new byte[] {1, 2, 3}, StandardOpenOption.APPEND);
        Files.createFile(FileNames.logFile(dir, 2));
        assertThatThrownBy(() -> LsmStore.open(dir, options))
                .isInstanceOf(CorruptionException.class)
                .hasMessageContaining("000001.log")
                .hasMessageContaining("not the newest");
    }

    @Test
    void aSecondOpenOfTheSameDirectoryFails() throws IOException {
        try (LsmStore first = LsmStore.open(dir, options)) {
            first.put(utf8("k"), utf8("v"));
            assertThatThrownBy(() -> LsmStore.open(dir, options))
                    .isInstanceOf(IOException.class).hasMessageContaining("locked");
        }
        try (LsmStore again = LsmStore.open(dir, options)) {
            assertThat(again.get(utf8("k"))).isEqualTo(utf8("v"));
        }
    }

    @Test
    void openCreatesMissingDirectoriesAndAManifest() throws IOException {
        Path nested = dir.resolve("a").resolve("b");
        try (LsmStore store = LsmStore.open(nested, options)) {
            assertThat(store.versionForTesting().totalFiles()).isZero();
            assertThat(Files.exists(FileNames.logFile(nested, 1))).isTrue();
            assertThat(Files.exists(FileNames.manifest(nested))).isTrue();
        }
    }

    @Test
    void everyWriteSyncsOncePerRecordAndNoneNeverSyncsUntilClose() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 10; i++) {
                store.put(utf8("k" + i), utf8("v"));
            }
            assertThat(store.stats().walRecords()).isEqualTo(10);
            assertThat(store.stats().walSyncs()).isEqualTo(10);
        }
        Options none = options.toBuilder().syncPolicy(SyncPolicy.NONE).build();
        LsmStore store = LsmStore.open(dir, none);
        for (int i = 0; i < 10; i++) {
            store.put(utf8("k" + i), utf8("v"));
        }
        assertThat(store.stats().walSyncs()).isZero();
        store.write(new WriteBatch().put(utf8("forced"), utf8("v")), WriteOptions.SYNC);
        assertThat(store.stats().walSyncs()).as("a per-write sync override").isEqualTo(1);
        store.close();
        assertThat(store.stats().walSyncs()).as("close syncs").isEqualTo(2);
    }

    @Test
    void aPeriodicPolicySyncsInTheBackground() throws Exception {
        Options periodic = options.toBuilder().syncPolicy(SyncPolicy.periodic(Duration.ofMillis(20))).build();
        try (LsmStore store = LsmStore.open(dir, periodic)) {
            store.put(utf8("k"), utf8("v"));
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (store.stats().walSyncs() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(store.stats().walSyncs()).isPositive();
        }
    }

    @Test
    void aBatchLargerThanALogRecordIsRejected() throws IOException {
        Options big = options.toBuilder().maxValueSize(Options.VALUE_SIZE_LIMIT).build();
        try (LsmStore store = LsmStore.open(dir, big)) {
            WriteBatch batch = new WriteBatch();
            for (int i = 0; i < 3; i++) {
                batch.put(utf8("k" + i), new byte[Options.VALUE_SIZE_LIMIT]);
            }
            assertThatThrownBy(() -> store.write(batch))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch");
        }
    }

    /** Stops the store without a clean close: synced data stays, open handles die, the lock is released. */
    private void crash(LsmStore store) throws IOException {
        env.simulatePowerLoss();
        try {
            store.close();
        } catch (IOException expected) {
            // Its handles died with the simulated crash.
        }
    }

    private List<Path> files(String suffix) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(suffix)).toList();
        }
    }

    private static void flipByte(Path file, int offset) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        bytes[offset] ^= (byte) 0xFF;
        Files.write(file, bytes);
    }
}
