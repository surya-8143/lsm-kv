package io.github.surya_8143.lsmkv.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.Manifest;
import io.github.surya_8143.lsmkv.version.ManifestState;
import io.github.surya_8143.lsmkv.version.VersionEdit.LeveledFile;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class InvariantCheckerTest {

    private Path dir;
    private final InvariantChecker checker = new InvariantChecker(NoSyncEnv.INSTANCE);

    @BeforeEach
    void createDir() throws IOException {
        dir = TempDirs.create("invariants");
    }

    @AfterEach
    void deleteDir() throws IOException {
        TempDirs.deleteRecursively(dir);
    }

    @Test
    void aStoreThatFlushesAndCompactsPassesEveryCheck() throws IOException {
        Options options = Options.forTesting().toBuilder().env(checker).syncPolicy(SyncPolicy.NONE)
                .memtableSize(4 * 1024).targetFileSize(4 * 1024).level1MaxBytes(16 * 1024).build();
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 3_000; i++) {
                store.put(bytes("key%05d".formatted(i % 1_000)), bytes("value-" + i));
            }
            store.awaitBackgroundIdleForTesting();
            assertThat(store.stats().compactions()).isPositive();
            store.compactAllForTesting();
        }
        assertThat(checker.manifestsChecked()).isGreaterThan(10);
        assertThat(checker.violations()).isEmpty();
        checker.assertClean();
    }

    @Test
    void reportsAListedTableThatIsMissingOrHasTheWrongSize() throws IOException {
        FileMeta present = table(7, 10, "a", "c");
        FileMeta missing = new FileMeta(9, 10, bytes("d"), bytes("f"), 1);
        FileMeta resized = new FileMeta(table(5, 10, "g", "h").number(), 11, bytes("g"), bytes("h"), 1);
        commit(new LeveledFile(0, missing), new LeveledFile(0, present), new LeveledFile(0, resized));

        assertThat(checker.violations()).hasSize(2).anySatisfy(v -> assertThat(v).contains("table 9 (level 0), which is not on disk"))
                .anySatisfy(v -> assertThat(v).contains("table 5 as 11 bytes, but the file has 10"));
        assertThatThrownBy(checker::assertClean).isInstanceOf(AssertionError.class)
                .hasMessageContaining("2 invariant violation(s) after 1 MANIFEST(s)");
    }

    @Test
    void reportsLevelZeroOutOfOrderOverlapsInDeeperLevelsAndDuplicates() throws IOException {
        commit(new LeveledFile(0, table(5, 10, "a", "z")), new LeveledFile(0, table(8, 10, "a", "z")),
                new LeveledFile(1, table(10, 10, "a", "m")), new LeveledFile(1, table(11, 10, "k", "z")),
                new LeveledFile(2, table(12, 10, "a", "b")), new LeveledFile(3, table(12, 10, "a", "b")));

        assertThat(checker.violations()).hasSize(3)
                .anySatisfy(v -> assertThat(v).contains("level 0 is not newest first (table 5 before 8)"))
                .anySatisfy(v -> assertThat(v).contains("level 1 tables 10 and 11 overlap or are out of order"))
                .anySatisfy(v -> assertThat(v).contains("lists table 12 twice"));
    }

    @Test
    void reportsLevelsListedOutOfOrder() throws IOException {
        commit(new LeveledFile(2, table(3, 10, "a", "b")), new LeveledFile(1, table(4, 10, "c", "d")));

        assertThat(checker.violations()).singleElement().asString().contains("lists level 1 after level 2");
    }

    @Test
    void aValidLayoutHasNoViolations() throws IOException {
        commit(new LeveledFile(0, table(9, 10, "a", "z")), new LeveledFile(0, table(8, 10, "a", "z")),
                new LeveledFile(1, table(4, 10, "a", "f")), new LeveledFile(1, table(6, 10, "g", "z")));

        assertThat(checker.manifestsChecked()).isEqualTo(1);
        checker.assertClean();
    }

    @Test
    void reportsDeletingATableTheLatestManifestStillLists() throws IOException {
        commit(new LeveledFile(1, table(7, 10, "a", "c")));
        table(8, 10, "d", "e");

        checker.delete(FileNames.tableFile(dir, 8));
        assertThat(checker.violations()).isEmpty();
        checker.delete(FileNames.tableFile(dir, 7));
        assertThat(checker.violations()).singleElement().asString()
                .contains("deleted table 7 while the MANIFEST still lists it");

        commit();
        table(7, 10, "a", "c");
        checker.delete(FileNames.tableFile(dir, 7));
        assertThat(checker.violations()).hasSize(1);
    }

    @Test
    void knowsWhatAManifestWrittenBeforeItStartedLists() throws IOException {
        Manifest.write(NioEnv.INSTANCE, dir, state(new LeveledFile(1, table(7, 10, "a", "c"))));

        checker.delete(FileNames.tableFile(dir, 7));

        assertThat(checker.manifestsChecked()).isZero();
        assertThat(checker.violations()).singleElement().asString().contains("deleted table 7");
    }

    private void commit(LeveledFile... files) throws IOException {
        Manifest.write(checker, dir, state(files));
    }

    private static ManifestState state(LeveledFile... files) {
        return new ManifestState(100, 1, 7, new byte[7][], List.of(files));
    }

    private FileMeta table(long number, int size, String smallest, String largest) throws IOException {
        Files.write(FileNames.tableFile(dir, number), new byte[size]);
        return new FileMeta(number, size, bytes(smallest), bytes(largest), 1);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
