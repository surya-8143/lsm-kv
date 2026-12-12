package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Flushing memtables to level-0 tables, and reading through every layer. */
class LsmStoreFlushTest {

    @TempDir
    Path dir;

    /** These tests are about flushes and level 0, so compaction never triggers; CompactionTest covers it. */
    private final Options options = Options.forTesting().toBuilder()
            .l0CompactionTrigger(1_000).l0SlowdownTrigger(1_000).l0StopTrigger(1_000).build();

    @Test
    void writesBeyondTheMemtableSizeAreFlushedAndStayReadable() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 200; i++) {
                store.put(key(i), new byte[100]);
            }
            assertThat(store.stats().flushes()).as("a 4 KiB memtable flushes many times").isGreaterThan(3);
            assertThat(store.versionForTesting().files(0)).hasSizeGreaterThan(3);
            for (int i = 0; i < 200; i++) {
                assertThat(store.get(key(i))).as("key %d", i).hasSize(100);
            }
            assertThat(scanKeys(store)).hasSize(200).isSorted();
        }
    }

    @Test
    void everyTableIsOpenedOnceAndClosedAtShutdown() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        for (int i = 0; i < 200; i++) {
            store.put(key(i), new byte[100]);
        }
        int tables = store.versionForTesting().totalFiles();
        assertThat(store.openTablesForTesting()).as("one handle per live table").isEqualTo(tables);
        store.close();
        assertThat(store.openTablesForTesting()).isZero();

        LsmStore reopened = LsmStore.open(dir, options);
        assertThat(reopened.openTablesForTesting()).isEqualTo(reopened.versionForTesting().totalFiles());
        reopened.close();
        assertThat(reopened.openTablesForTesting()).isZero();
        try (Stream<Path> files = Files.list(dir)) {
            assertThat(files.filter(p -> p.toString().endsWith(".sst")).count())
                    .as("closing deletes no live table").isEqualTo(reopened.versionForTesting().totalFiles());
        }
    }

    @Test
    void theNewestLayerAnswersAndTombstonesInTablesShadowOlderValues() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("k"), utf8("v1"));
            store.flushForTesting();
            assertThat(store.get(utf8("k"))).isEqualTo(utf8("v1"));
            assertThat(store.stats().getsFromLevel(0)).isEqualTo(1);

            store.put(utf8("k"), utf8("v2"));
            assertThat(store.get(utf8("k"))).as("memtable beats L0").isEqualTo(utf8("v2"));
            store.flushForTesting();
            assertThat(store.get(utf8("k"))).as("newer L0 table beats older").isEqualTo(utf8("v2"));

            store.delete(utf8("k"));
            store.flushForTesting();
            assertThat(store.get(utf8("k"))).as("a tombstone in the newest table").isNull();
            assertThat(scanKeys(store)).isEmpty();
            assertThat(store.versionForTesting().files(0)).hasSize(3);
        }
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(store.get(utf8("k"))).as("still deleted after reopen").isNull();
        }
    }

    @Test
    void levelZeroIsSearchedNewestFirst() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int round = 0; round < 5; round++) {
                store.put(utf8("shared"), utf8("round" + round));
                store.put(utf8("only" + round), utf8("x"));
                store.flushForTesting();
            }
            List<Long> numbers = store.versionForTesting().files(0).stream().map(FileMeta::number).toList();
            assertThat(numbers).isSortedAccordingTo((a, b) -> Long.compare(b, a));
            assertThat(store.get(utf8("shared"))).isEqualTo(utf8("round4"));
            assertThat(store.get(utf8("only0"))).isEqualTo(utf8("x"));
        }
    }

    @Test
    void aFlushDeletesTheLogsItMadeObsolete() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("k"), utf8("v"));
            assertThat(logFiles()).hasSize(1);
            store.flushForTesting();
            assertThat(logFiles()).as("only the new, current log remains").hasSize(1);
            assertThat(tableFiles()).hasSize(1);
        }
    }

    @Test
    void flushingAnEmptyMemtableDoesNothing() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.flushForTesting();
            assertThat(store.stats().flushes()).isZero();
            assertThat(tableFiles()).isEmpty();
        }
    }

    @Test
    void aCleanCloseLeavesEverythingInTables() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("a"), utf8("1"));
            store.put(utf8("b"), utf8("2"));
        }
        assertThat(logFiles()).as("close flushed the memtable and dropped the log").isEmpty();
        assertThat(tableFiles()).hasSize(1);
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(store.get(utf8("a"))).isEqualTo(utf8("1"));
            assertThat(store.get(utf8("b"))).isEqualTo(utf8("2"));
        }
    }

    @Test
    void openDeletesOrphanTablesAndRejectsMissingOnes() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("k"), utf8("v"));
        }
        Path orphan = dir.resolve("000999.sst");
        Files.write(orphan, new byte[] {1, 2, 3});
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(Files.exists(orphan)).as("not in the MANIFEST, so deleted").isFalse();
            assertThat(store.get(utf8("k"))).isEqualTo(utf8("v"));
        }

        for (Path table : tableFiles()) {
            Files.delete(table);
        }
        assertThatThrownBy(() -> LsmStore.open(dir, options)).isInstanceOf(IOException.class);
    }

    @Test
    void newFileNumbersNeverCollideWithFilesOnDisk() throws IOException {
        Files.createDirectories(dir);
        Files.write(dir.resolve("000500.log"), new byte[0]);
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("k"), utf8("v"));
            store.flushForTesting();
            assertThat(store.versionForTesting().files(0).getFirst().number()).isGreaterThan(500);
        }
    }

    private static byte[] key(int i) {
        return utf8("key%05d".formatted(i));
    }

    private static List<String> scanKeys(LsmStore store) throws IOException {
        List<String> keys = new ArrayList<>();
        try (KvIterator it = store.scan(null, null)) {
            it.forEachRemaining(e -> keys.add(Bytes.string(e.key())));
        }
        return keys;
    }

    private List<Path> logFiles() throws IOException {
        return filesEndingWith(".log");
    }

    private List<Path> tableFiles() throws IOException {
        return filesEndingWith(".sst");
    }

    private List<Path> filesEndingWith(String suffix) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(suffix)).sorted().toList();
        }
    }
}
