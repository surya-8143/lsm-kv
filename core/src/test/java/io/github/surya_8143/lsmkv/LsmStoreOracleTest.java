package io.github.surya_8143.lsmkv;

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
 * Runs {@code jqwik.tries.default} sequences (1,000 per build, 50,000 nightly).
 */
class LsmStoreOracleTest {

    /** Phase 3: reopen and flush; compaction arrives in Phase 5. */
    private static final EnumSet<Capability> CAPABILITIES = EnumSet.of(Capability.REOPEN, Capability.FLUSH);

    @Property
    void behavesLikeATreeMap(@ForAll("operations") List<Op> ops, @ForAll("configurations") Options options)
            throws IOException {
        Path dir = TempDirs.create("oracle");
        try (StoreTarget target = new StoreTarget(dir, options)) {
            OracleModel.run(ops, target);
        } finally {
            TempDirs.deleteRecursively(dir);
        }
    }

    @Provide
    Arbitrary<List<Op>> operations() {
        return OracleModel.operations(CAPABILITIES);
    }

    /**
     * Every combination of Bloom filters on/off, block cache on/off and restart interval 1/16; each
     * sequence draws one, so all eight are covered every build. fsync doesn't change what a live or
     * cleanly reopened store returns, so it's off here for speed; durability has its own tests.
     */
    @Provide
    Arbitrary<Options> configurations() {
        List<Options> all = new ArrayList<>();
        for (int bloomBits : new int[] {0, 10}) {
            for (long cacheBytes : new long[] {0, 64 * 1024}) {
                for (int restartInterval : new int[] {1, 16}) {
                    all.add(Options.forTesting().toBuilder().syncPolicy(SyncPolicy.NONE).bloomBitsPerKey(bloomBits)
                            .blockCacheBytes(cacheBytes).blockRestartInterval(restartInterval).build());
                }
            }
        }
        return Arbitraries.of(all);
    }
}
