package io.github.surya_8143.lsmkv.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.raft.HardState;
import io.github.surya_8143.lsmkv.raft.LogEntry;
import io.github.surya_8143.lsmkv.raft.MemoryRaftStorage;
import io.github.surya_8143.lsmkv.raft.RaftCore;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** The simulator's own checks: they must notice a broken cluster, and a run must replay exactly. */
class SimClusterTest {

    private static MemoryRaftStorage storage(HardState hs, LogEntry... entries) {
        MemoryRaftStorage s = new MemoryRaftStorage();
        s.save(hs, 0, List.of(entries));
        return s;
    }

    private static LogEntry e(long index, long term, String command) {
        return new LogEntry(index, term, Bytes.utf8(command));
    }

    @Test
    void logsThatAgreeOnAnEntryButDifferBeforeItAreCaught() {
        HardState hs = new HardState(2, RaftCore.NONE, 0);
        assertThatThrownBy(() -> new SimCluster(1, false, 1 << 20, List.of(
                storage(hs, e(1, 1, "a"), e(2, 2, "b")),
                storage(hs, e(1, 1, "x"), e(2, 2, "b")),
                storage(hs))))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("Log Matching");
    }

    @Test
    void twoNodesCommittingDifferentEntriesAtOneIndexAreCaught() {
        assertThatThrownBy(() -> new SimCluster(1, false, 1 << 20, List.of(
                storage(new HardState(1, RaftCore.NONE, 1), e(1, 1, "a")),
                storage(new HardState(2, RaftCore.NONE, 1), e(1, 2, "b")),
                storage(HardState.EMPTY))))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("committed");
    }

    @Test
    void failuresNameTheSeedAndTheRecentEvents() {
        SimCluster c = new SimCluster(3, 99, true, 1 << 20);
        c.tickAll(1);
        assertThatThrownBy(() -> c.awaitLeader(1))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("seed 99")
                .hasMessageContaining("tick 1")
                .hasMessageContaining("-Dlsmkv.raft.seed=99");
    }

    @Test
    void theSameSeedGivesTheSameRun() {
        long seed = new SplittableRandom().nextLong();
        assertThat(run(seed)).as("seed %d", seed).isEqualTo(run(seed));
    }

    private static String run(long seed) {
        SimCluster c = new SimCluster(5, seed, true, 64);
        c.runRandom(1_000, 0.02);
        int steps = c.checkLiveness(500);
        return c.stats() + " converged after " + steps + " " + c.node(1).storage().entries();
    }
}
