package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.testkit.InvariantChecker;
import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.testkit.OracleModel;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Capability;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Op;
import io.github.surya_8143.lsmkv.testkit.StoreTarget;
import io.github.surya_8143.lsmkv.testkit.TempDirs;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

/**
 * The store must behave exactly like a {@code TreeMap} for any sequence of operations it supports.
 * Runs {@code jqwik.tries.default} sequences (1,000 per build, 50,000 nightly). An
 * {@link InvariantChecker} checks every MANIFEST each sequence commits.
 */
class LsmStoreOracleTest {

    /** Everything the store supports since Phase 5: reopen, flush and compact-all. */
    private static final EnumSet<Capability> CAPABILITIES =
            EnumSet.of(Capability.REOPEN, Capability.FLUSH, Capability.COMPACT_ALL);

    @Property
    void behavesLikeATreeMap(@ForAll("operations") List<Op> ops, @ForAll("configurations") Options options)
            throws IOException {
        Path dir = TempDirs.create("oracle");
        InvariantChecker checker = new InvariantChecker(NoSyncEnv.INSTANCE);
        try (StoreTarget target = new StoreTarget(dir, options.toBuilder().env(checker).build())) {
            OracleModel.run(ops, target);
        } finally {
            TempDirs.deleteRecursively(dir);
        }
        checker.assertClean();
    }

    @Provide
    Arbitrary<List<Op>> operations() {
        return OracleModel.operations(CAPABILITIES);
    }

    /**
     * Every combination of Bloom filters on/off, block cache on/off, restart interval 1/16 and three
     * tree shapes: {@code forTesting()} sizes; a "tiny tree" (2 KiB memtables and tables, a 4 KiB
     * level 1 doubling per level, level-0 triggers 2/3/4) in which a sequence's few dozen KB spread
     * over several levels and writes hit every kind of stall; and the same tiny sizes with universal
     * compaction, so runs are merged (and the slowdown fallback taken) every few writes. Each sequence
     * draws one configuration, so all 24 are covered every build. fsync doesn't change what a live or
     * cleanly reopened store returns, so both the log policy and the env skip it here, for speed;
     * durability has its own tests.
     */
    @Provide
    Arbitrary<Options> configurations() {
        List<Options> all = new ArrayList<>();
        for (String shape : new String[] {"testing", "tiny", "universal"}) {
            for (int bloomBits : new int[] {0, 10}) {
                for (long cacheBytes : new long[] {0, 64 * 1024}) {
                    for (int restartInterval : new int[] {1, 16}) {
                        Options.Builder b = Options.forTesting().toBuilder().syncPolicy(SyncPolicy.NONE).env(NoSyncEnv.INSTANCE)
                                .bloomBitsPerKey(bloomBits).blockCacheBytes(cacheBytes)
                                .blockRestartInterval(restartInterval);
                        if (!shape.equals("testing")) {
                            b.memtableSize(2 * 1024).targetFileSize(2 * 1024).level1MaxBytes(4 * 1024)
                                    .levelMultiplier(2).l0CompactionTrigger(2).l0SlowdownTrigger(3).l0StopTrigger(4);
                        }
                        if (shape.equals("universal")) {
                            b.compactionStyle(CompactionStyle.UNIVERSAL);
                        }
                        all.add(b.build());
                    }
                }
            }
        }
        return Arbitraries.of(all);
    }
}
