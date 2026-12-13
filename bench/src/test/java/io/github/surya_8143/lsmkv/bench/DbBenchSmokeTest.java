package io.github.surya_8143.lsmkv.bench;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.CompactionStyle;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Every store runs every workload at a tiny size, so a broken harness fails the build, not a benchmark night. */
class DbBenchSmokeTest {

    @TempDir
    Path dir;

    @ParameterizedTest(name = "{0} {1} sync={2}")
    @CsvSource({
        "lsm, fillrandom, every", "lsm, fillseq, none", "lsm, readrandom, none", "lsm, readmissing, none",
        "lsm, readhot, none", "lsm, scan100, none", "lsm, overwrite, periodic", "lsm, mixed90, none", "lsm, mixed50, every",
        "rocks, fillrandom, every", "rocks, fillseq, none", "rocks, readrandom, none", "rocks, scan100, none",
        "rocks, overwrite, periodic", "rocks, mixed50, none",
        "bitcask, fillrandom, every", "bitcask, fillseq, none", "bitcask, readrandom, none", "bitcask, readmissing, none",
        "bitcask, overwrite, periodic", "bitcask, mixed90, none",
        "map, fillrandom, none", "map, readrandom, none", "map, scan100, none", "map, mixed50, none",
    })
    void runs(String store, String workload, String sync) throws Exception {
        DbBench.Config config = new DbBench.Config(store, workload, sync, 2, 2_000, 1_000, 100, 10, 8, 4096, 16,
                CompactionStyle.LEVELED, dir);
        DbBench.Result result = DbBench.run(config);

        assertThat(result.seconds()).isPositive();
        assertThat(result.latencyNanos().getTotalCount()).isEqualTo(config.ops());
        if (store.equals("map")) {
            assertThat(result.diskBytes()).isZero();
        } else {
            assertThat(result.diskBytes()).isPositive();
            assertThat(result.diskAmplification()).isPositive();
        }
        if (!config.isRead() && !store.equals("map")) {
            assertThat(result.writeAmplification(true)).as("write amplification").isPositive();
        }
        try (Stream<Path> left = Files.list(dir)) {
            assertThat(left).as("run directories are deleted").isEmpty();
        }
    }
}
