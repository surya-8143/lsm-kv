package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * An open iterator keeps tables that a compaction replaced readable, and their files on disk; they
 * are deleted once it closes. On Windows an open file can't be deleted at all, so this ordering is
 * what makes compaction work there.
 */
class PinnedFilesTest {

    @TempDir
    Path dir;

    @Test
    void anOpenIteratorKeepsCompactedAwayTablesUntilItCloses() throws IOException {
        Options options = Options.forTesting().toBuilder().syncPolicy(SyncPolicy.NONE).env(NoSyncEnv.INSTANCE).build();
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int round = 0; round < 3; round++) {
                for (int i = 0; i < 20; i++) {
                    store.put(utf8("key%02d".formatted(i)), utf8("round" + round));
                }
                store.flushForTesting();
            }
            List<Long> before = new ArrayList<>();
            store.versionForTesting().allFiles().forEach(f -> before.add(f.file().number()));
            assertThat(before).hasSize(3);

            KvIterator scan = store.scan(null, null);
            store.put(utf8("key00"), utf8("after the scan started"));
            store.compactAllForTesting();

            List<FileMeta> now = store.versionForTesting().files(6);
            assertThat(now).hasSize(1);
            assertThat(before).doesNotContain(now.getFirst().number());
            for (long number : before) {
                assertThat(Files.exists(FileNames.tableFile(dir, number))).as("table %d is pinned", number).isTrue();
            }
            assertThat(store.openTablesForTesting()).as("3 pinned + 1 live").isEqualTo(4);

            List<String> seen = new ArrayList<>();
            scan.forEachRemaining(e -> seen.add(Bytes.string(e.key()) + "=" + Bytes.string(e.value())));
            assertThat(seen).hasSize(20).allMatch(s -> s.endsWith("=round2"));
            scan.close();

            for (long number : before) {
                assertThat(Files.exists(FileNames.tableFile(dir, number))).as("table %d deleted", number).isFalse();
            }
            assertThat(store.openTablesForTesting()).isEqualTo(1);
            assertThat(store.get(utf8("key00"))).isEqualTo(utf8("after the scan started"));
        }
    }
}
