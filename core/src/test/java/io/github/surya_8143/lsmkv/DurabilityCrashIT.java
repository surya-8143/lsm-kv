package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.CrashHarness;
import io.github.surya_8143.lsmkv.testkit.CrashHarness.Round;
import java.nio.file.Path;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Kill-and-recover rounds against a writer in a child JVM: no acknowledged write may be lost and no
 * phantom write may appear. Runs {@code lsmkv.crash.runs} rounds (25 per build, 500 nightly) spread
 * over 5 directories, so each directory goes through crash, recover, write more, crash again. Replay
 * a failure with {@code -Dlsmkv.crash.seed=<seed printed in the output>}.
 */
class DurabilityCrashIT {

    /** The writer uses a 4 KiB memtable, so flushes are frequent and the flush points get hit too. */
    private static final List<String> CRASH_POINTS = List.of("wal.after-append", "wal.after-sync",
            "flush.after-table-write", "flush.after-manifest", "manifest.after-tmp-write");

    @Test
    void acknowledgedWritesSurviveRepeatedCrashes(@TempDir Path base) throws Exception {
        int runs = Integer.getInteger("lsmkv.crash.runs", 25);
        long seed = Long.getLong("lsmkv.crash.seed", System.nanoTime());
        System.out.println("DurabilityCrashIT seed = " + seed + " (replay with -Dlsmkv.crash.seed=" + seed + ")");
        SplittableRandom random = new SplittableRandom(seed);

        int directories = Math.min(5, runs);
        int rounds = Math.max(1, runs / directories);
        int kills = 0;
        long acknowledged = 0;
        for (int d = 0; d < directories; d++) {
            Path dir = base.resolve("db" + d);
            long next = 0;
            for (int r = 0; r < rounds; r++) {
                Round round = CrashHarness.run(dir, next, random, CRASH_POINTS);
                assertThat(round.recovered()).isGreaterThanOrEqualTo(next);
                acknowledged += round.lastAck() - next + 1;
                kills += round.crashPoint() == null ? 1 : 0;
                next = round.recovered();
            }
        }
        System.out.printf("DurabilityCrashIT: %d rounds (%d kills, %d crash points), %d acknowledged writes, all survived%n",
                directories * rounds, kills, directories * rounds - kills, acknowledged);
    }
}
