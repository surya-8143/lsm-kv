package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.testkit.OracleModel;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Capability;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Op;
import io.github.surya_8143.lsmkv.testkit.StoreTarget;
import io.github.surya_8143.lsmkv.testkit.TempDirs;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

/**
 * The store must behave exactly like a {@code TreeMap} for any sequence of operations it supports.
 * Runs {@code jqwik.tries.default} sequences (1,000 per build, 50,000 nightly).
 */
class LsmStoreOracleTest {

    /** Phase 2: the write-ahead log makes reopening meaningful; flush and compaction come later. */
    private static final EnumSet<Capability> CAPABILITIES = EnumSet.of(Capability.REOPEN);

    /**
     * fsync doesn't change what a live store or a cleanly reopened store returns, so skip it here for
     * speed; durability under crashes and power loss has its own tests.
     */
    private static final Options OPTIONS = Options.forTesting().toBuilder().syncPolicy(SyncPolicy.NONE).build();

    @Property
    void behavesLikeATreeMap(@ForAll("operations") List<Op> ops) throws IOException {
        Path dir = TempDirs.create("oracle");
        try (StoreTarget target = new StoreTarget(dir, OPTIONS)) {
            OracleModel.run(ops, target);
        } finally {
            TempDirs.deleteRecursively(dir);
        }
    }

    @Provide
    Arbitrary<List<Op>> operations() {
        return OracleModel.operations(CAPABILITIES);
    }
}
