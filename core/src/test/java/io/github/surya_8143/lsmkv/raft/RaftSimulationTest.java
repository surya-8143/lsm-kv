package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.SimCluster;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/**
 * Deterministic simulation testing in the FoundationDB/TigerBeetle style: random clusters under random
 * faults, with Raft's safety properties checked after every step (see {@link SimCluster}) and liveness
 * checked at the end.
 *
 * <p>Each run picks, from its seed: 3 or 5 nodes, pre-vote on (3 in 4 runs) or off, 1 MiB or 64-byte
 * messages (the latter forces multi-message catch-up), and a fault rate of 0.5%, 2% or 5% of steps.
 * It runs 2,000 random steps, then heals everything and must converge within 500 fault-free steps.
 *
 * <p>{@code lsmkv.raft.seeds} runs (100 per build, 10,000 nightly) start from a fresh random seed each
 * time, so builds keep exploring new schedules. A failure names its seed; {@code -Dlsmkv.raft.seed=<n>}
 * replays exactly that run.
 */
class RaftSimulationTest {

    private static final int STEPS = 2_000;
    private static final int LIVENESS_STEPS = 500;

    @Test
    void randomRunsStaySafeAndConverge() {
        Long replay = Long.getLong("lsmkv.raft.seed");
        if (replay != null) {
            System.out.println("replaying seed " + replay + ": " + run(replay).stats());
            return;
        }
        int seeds = Integer.getInteger("lsmkv.raft.seeds", 100);
        long base = new SplittableRandom().nextLong();
        long acknowledged = 0;
        long withCrashes = 0;
        int slowest = 0;
        for (int i = 0; i < seeds; i++) {
            SimCluster c = run(base + i);
            acknowledged += c.acknowledgedCount();
            withCrashes += c.stats().startsWith("crashes 0,") ? 0 : 1;
            slowest = Math.max(slowest, c.convergedAfter());
        }
        System.out.printf("raft simulation: %d seeds from %d, %d acknowledged proposals, slowest convergence %d steps%n",
                seeds, base, acknowledged, slowest);
        // Guard against a simulation that is "safe" because nothing happens.
        assertThat(acknowledged).as("acknowledged proposals over %d runs", seeds).isGreaterThan(seeds * 10L);
        assertThat(withCrashes).as("runs with at least one crash").isGreaterThan(seeds / 2);
    }

    @Test
    void aSeedReplaysExactly() {
        long seed = 20261213;
        assertThat(run(seed).stats()).isEqualTo(run(seed).stats());
    }

    /** One simulated run; its shape (size, pre-vote, message size, fault rate) comes from the seed. */
    static SimCluster run(long seed) {
        SplittableRandom shape = new SplittableRandom(seed ^ 0x5DEECE66DL);
        int size = shape.nextBoolean() ? 3 : 5;
        boolean preVote = shape.nextInt(4) != 0;
        long maxMessageBytes = shape.nextBoolean() ? 1 << 20 : 64;
        double faultRate = new double[] {0.005, 0.02, 0.05}[shape.nextInt(3)];
        SimCluster cluster = new SimCluster(size, seed, preVote, maxMessageBytes);
        cluster.runRandom(STEPS, faultRate);
        cluster.checkLiveness(LIVENESS_STEPS);
        return cluster;
    }
}
