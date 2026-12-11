package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.testkit.OracleModel;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Capability;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Op;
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

    /** Phase 1: the store is in memory only, so there is nothing to reopen, flush or compact. */
    private static final EnumSet<Capability> CAPABILITIES = EnumSet.noneOf(Capability.class);

    @Property
    void behavesLikeATreeMap(@ForAll("operations") List<Op> ops) throws IOException {
        try (LsmStore store = LsmStore.open(Path.of("unused-in-phase-1"), Options.forTesting())) {
            OracleModel.run(ops, new OracleModel.Target() {
                @Override
                public KvStore store() {
                    return store;
                }

                @Override
                public void reopen() {
                    throw new UnsupportedOperationException("not supported until Phase 3");
                }

                @Override
                public void flush() {
                    throw new UnsupportedOperationException("not supported until Phase 3");
                }

                @Override
                public void compactAll() {
                    throw new UnsupportedOperationException("not supported until Phase 5");
                }
            });
        }
    }

    @Provide
    Arbitrary<List<Op>> operations() {
        return OracleModel.operations(CAPABILITIES);
    }
}
