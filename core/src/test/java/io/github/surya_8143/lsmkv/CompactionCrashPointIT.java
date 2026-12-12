package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.testkit.CrashHarness;
import io.github.surya_8143.lsmkv.testkit.CrashHarness.Round;
import java.nio.file.Path;
import java.util.SplittableRandom;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Crashes the writer process in the middle of a compaction, which with its 4 KiB memtable and a
 * level-0 trigger of 4 runs every dozen or so writes. Two points:
 * <ul>
 *   <li>{@code compaction.after-outputs}: the merged tables are written and synced, but no MANIFEST
 *       names them. Recovery must keep the inputs and delete the outputs as orphans.</li>
 *   <li>{@code compaction.after-manifest}: the MANIFEST names the outputs, but the inputs it dropped
 *       are still on disk. Recovery must use the outputs and delete the inputs.</li>
 * </ul>
 * After every crash: acknowledged data is intact, no orphan table or {@code MANIFEST.tmp} remains,
 * every table the MANIFEST names exists, and recovering a second time changes nothing. Each round
 * lets the point pass 0-3 times first, so crashes land at different compactions and levels.
 */
class CompactionCrashPointIT {

    private static final int ROUNDS_PER_POINT = 4;

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"compaction.after-outputs", "compaction.after-manifest"})
    void crashingMidCompactionLosesNothingAndLeavesNoDebris(String crashPoint, @TempDir Path dir) throws Exception {
        SplittableRandom random = new SplittableRandom(crashPoint.hashCode());
        long next = 0;
        for (int round = 0; round < ROUNDS_PER_POINT; round++) {
            Round result = CrashHarness.run(dir, next, crashPoint, random.nextInt(4), 0);
            assertThat(result.exitCode()).as("halted at %s", crashPoint).isEqualTo(CrashPoints.EXIT_CODE);
            assertThat(result.recovered()).isGreaterThanOrEqualTo(next);

            CrashHarness.checkFiles(dir);
            long again = CrashHarness.verify(dir, result.lastAck());
            assertThat(again).as("recovery is idempotent").isEqualTo(result.recovered());
            CrashHarness.checkFiles(dir);
            next = result.recovered();
        }
    }
}
