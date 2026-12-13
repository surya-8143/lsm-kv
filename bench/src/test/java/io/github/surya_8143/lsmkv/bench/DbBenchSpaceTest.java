package io.github.surya_8143.lsmkv.bench;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** How DbBench adds up a store's files. */
class DbBenchSpaceTest {

    @TempDir
    Path dir;

    /**
     * A store may delete a file between the directory listing and the size lookup (a compaction's
     * inputs, a renamed MANIFEST.tmp, RocksDB's obsolete files). That once aborted a whole benchmark run
     * with NoSuchFileException; such a file now counts as zero bytes.
     */
    @Test
    void aFileThatVanishesBeforeItIsSizedCountsAsZero() throws Exception {
        Path kept = Files.write(dir.resolve("000007.sst"), new byte[100]);
        Path gone = dir.resolve("MANIFEST.tmp");

        assertThat(DbBench.sizeOf(List.of(kept, gone))).isEqualTo(100);
    }
}
