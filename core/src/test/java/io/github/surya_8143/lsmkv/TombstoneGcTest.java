package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.InvariantChecker;
import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Deleted data really goes away: once everything is deleted and compacted, no table is left. */
class TombstoneGcTest {

    private static final int KEYS = 100_000;

    @TempDir
    Path dir;

    @ParameterizedTest
    @EnumSource(CompactionStyle.class)
    void deletingEverythingAndCompactingLeavesNoTables(CompactionStyle style) throws IOException {
        InvariantChecker checker = new InvariantChecker(NoSyncEnv.INSTANCE);
        Options options = Options.defaults().toBuilder().memtableSize(512 * 1024).targetFileSize(256 * 1024)
                .level1MaxBytes(1024 * 1024).compactionStyle(style).syncPolicy(SyncPolicy.NONE).env(checker).build();
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < KEYS; i++) {
                store.put(key(i), utf8("value-" + i));
            }
            store.awaitBackgroundIdleForTesting();
            assertThat(store.versionForTesting().totalFiles()).isPositive();
            assertThat(store.stats().compactions()).as("the inserts alone caused compactions").isPositive();

            WriteBatch batch = new WriteBatch();
            for (int i = 0; i < KEYS; i++) {
                batch.delete(key(i));
                if (batch.count() == 1_000) {
                    store.write(batch);
                    batch = new WriteBatch();
                }
            }
            assertThat(store.get(key(12_345))).isNull();

            store.compactAllForTesting();
            assertThat(store.versionForTesting().totalFiles()).as("every value and tombstone dropped").isZero();
            assertThat(tableFiles()).as("and their files deleted").isZero();
            try (KvIterator it = store.scan(null, null)) {
                assertThat(it.hasNext()).isFalse();
            }
        }
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(store.versionForTesting().totalFiles()).isZero();
            assertThat(store.get(key(0))).isNull();
        }
        checker.assertClean();
    }

    private long tableFiles() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(".sst")).count();
        }
    }

    private static byte[] key(int i) {
        return utf8("key%08d".formatted(i));
    }
}
