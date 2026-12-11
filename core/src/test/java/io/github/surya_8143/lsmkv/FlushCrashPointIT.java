package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.testkit.CrashHarness;
import io.github.surya_8143.lsmkv.testkit.CrashHarness.Round;
import java.nio.file.Path;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Crashes the writer at each step of a flush, which with a 4 KiB memtable happens every few writes:
 * after the table is written but before the MANIFEST lists it, after the MANIFEST is updated but
 * before old logs are deleted, and after the new MANIFEST reaches its temp file but before the
 * rename. After every crash: acknowledged data is intact, recovery leaves no orphan tables or
 * {@code MANIFEST.tmp}, every table the MANIFEST names exists, and recovering a second time works.
 */
class FlushCrashPointIT {

    private static final int ROUNDS_PER_POINT = 4;

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"flush.after-table-write", "flush.after-manifest", "manifest.after-tmp-write"})
    void crashingMidFlushLosesNothingAndLeavesNoDebris(String crashPoint, @TempDir Path dir) throws Exception {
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

    @Test
    void aCrashDuringRecoveryCanItselfBeRecovered(@TempDir Path dir) throws Exception {
        // Round 1: killed mid-run, leaving unflushed logs for the next open to replay.
        Round killed = CrashHarness.run(dir, 0, null, 0, 400);
        // Round 2: the next writer replays them, flushes, and halts writing its first MANIFEST,
        // before it has acknowledged anything.
        Round interrupted = CrashHarness.run(dir, killed.recovered(), "manifest.after-tmp-write", 0, 0);
        assertThat(interrupted.exitCode()).isEqualTo(CrashPoints.EXIT_CODE);
        assertThat(interrupted.lastAck()).as("halted during recovery").isEqualTo(killed.recovered() - 1);

        assertThat(interrupted.recovered()).as("round 1's acknowledged writes survive")
                .isGreaterThanOrEqualTo(killed.lastAck() + 1);
        CrashHarness.checkFiles(dir);
    }
}
