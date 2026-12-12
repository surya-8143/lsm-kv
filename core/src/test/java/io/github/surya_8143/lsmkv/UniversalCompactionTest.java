package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.InvariantChecker;
import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Universal (tiered) compaction: every table is a sorted run on level 0. */
class UniversalCompactionTest {

    @TempDir
    Path dir;

    private final InvariantChecker checker = new InvariantChecker(NoSyncEnv.INSTANCE);
    private final Options options = Options.forTesting().toBuilder()
            .syncPolicy(SyncPolicy.NONE).env(checker)
            .compactionStyle(CompactionStyle.UNIVERSAL).build();

    /** Every MANIFEST any test here committed passed the {@link InvariantChecker}. */
    @AfterEach
    void everyCommittedLayoutWasValid() {
        checker.assertClean();
    }

    @Test
    void dataStaysOnLevelZeroAsAFewSortedRunsAndTheNewestValueWins() throws IOException {
        Map<String, String> expected = new HashMap<>();
        SplittableRandom random = new SplittableRandom(5);
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 4_000; i++) {
                String key = "key%03d".formatted(random.nextInt(300));
                String value = "v%d-".formatted(i).repeat(5);
                store.put(utf8(key), utf8(value));
                expected.put(key, value);
            }
            store.awaitBackgroundIdleForTesting();

            Version v = store.versionForTesting();
            for (int level = 1; level < v.numLevels(); level++) {
                assertThat(v.files(level)).as("level %d", level).isEmpty();
            }
            assertThat(v.files(0).size()).as("runs").isLessThan(options.l0SlowdownTrigger());
            assertThat(store.stats().compactions()).isPositive();
            assertThat(store.stats().compactionBytesWritten(0)).as("outputs are level-0 runs").isPositive();
            assertThat(store.stats().trivialMoves()).isZero();
            assertMatches(store, expected);
        }
        try (LsmStore reopened = LsmStore.open(dir, options)) {
            assertMatches(reopened, expected);
        }
    }

    @Test
    void compactAllMergesEveryRunIntoOneUnsplitTableAndDropsTombstones() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 2_000; i++) {
                store.put(utf8("key%04d".formatted(i)), utf8("value-%d-".formatted(i).repeat(3)));
            }
            for (int i = 0; i < 2_000; i += 2) {
                store.delete(utf8("key%04d".formatted(i)));
            }
            store.compactAllForTesting();

            Version v = store.versionForTesting();
            assertThat(v.totalFiles()).isEqualTo(1);
            FileMeta run = v.files(0).getFirst();
            assertThat(run.size()).as("not split at targetFileSize").isGreaterThan(options.targetFileSize());
            assertThat(run.entries()).as("tombstones dropped with what they shadowed").isEqualTo(1_000);
            assertThat(store.get(utf8("key0001"))).isEqualTo(utf8("value-1-".repeat(3)));
            assertThat(store.get(utf8("key0000"))).isNull();

            for (int i = 1; i < 2_000; i += 2) {
                store.delete(utf8("key%04d".formatted(i)));
            }
            store.compactAllForTesting();
            assertThat(store.versionForTesting().totalFiles()).isZero();
            try (KvIterator scan = store.scan(null, null)) {
                assertThat(scan.hasNext()).isFalse();
            }
        }
    }

    private static void assertMatches(LsmStore store, Map<String, String> expected) throws IOException {
        for (Map.Entry<String, String> e : expected.entrySet()) {
            assertThat(store.get(utf8(e.getKey()))).as(e.getKey()).isEqualTo(utf8(e.getValue()));
        }
        int seen = 0;
        try (KvIterator scan = store.scan(null, null)) {
            while (scan.hasNext()) {
                scan.next();
                seen++;
            }
        }
        assertThat(seen).isEqualTo(expected.size());
    }
}
