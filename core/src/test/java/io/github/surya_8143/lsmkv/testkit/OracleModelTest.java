package io.github.surya_8143.lsmkv.testkit;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.WriteOptions;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Batch;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Capability;
import io.github.surya_8143.lsmkv.testkit.OracleModel.CompactAll;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Delete;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Flush;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Get;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Op;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Put;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Reopen;
import io.github.surya_8143.lsmkv.testkit.OracleModel.Scan;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests of the test kit itself: the oracle must generate what it promises and catch real bugs. */
class OracleModelTest {

    @TempDir
    Path dir;

    @Test
    void keySpaceHas200DistinctKeysOfEveryKind() {
        Set<String> distinct = OracleModel.KEY_SPACE.stream().map(Bytes::hex).collect(Collectors.toSet());
        assertThat(OracleModel.KEY_SPACE).hasSize(200);
        assertThat(distinct).hasSize(200);
        assertThat(distinct).contains(hex("k1"), hex("k10"), hex("k"), hex("k000"), "80000000", "ffffffff", "00");
        assertThat(OracleModel.kindsAmongFirst(OracleModel.HOT_KEYS))
                .as("the hot keys mix every kind")
                .containsExactlyInAnyOrder("string", "prefix-or-oddity", "integer");
    }

    @Test
    void sequencesUseOnlyEnabledCapabilities() {
        Set<Class<?>> withNone = opKinds(OracleModel.operations(EnumSet.noneOf(Capability.class)).sampleStream()
                .limit(300).toList());
        assertThat(withNone).contains(Put.class, Delete.class, Get.class, Scan.class, Batch.class)
                .doesNotContain(Reopen.class, Flush.class, CompactAll.class);

        Set<Class<?>> withAll = opKinds(OracleModel.operations(EnumSet.allOf(Capability.class)).sampleStream()
                .limit(300).toList());
        assertThat(withAll).contains(Reopen.class, Flush.class, CompactAll.class);
    }

    @Test
    void aCorrectStorePasses() throws IOException {
        List<Op> ops = List.of(
                new Put(utf8("a"), utf8("1")),
                new Put(utf8("b"), utf8("2")),
                new Delete(utf8("a")),
                new Get(utf8("a")),
                new Get(utf8("b")),
                new Scan(null, null, 10));
        try (LsmStore store = LsmStore.open(dir, Options.forTesting())) {
            OracleModel.run(ops, target(store));
        }
    }

    @Test
    void catchesALostDelete() throws IOException {
        List<Op> ops = List.of(new Put(utf8("k"), utf8("v")), new Delete(utf8("k")), new Get(utf8("k")));
        try (LsmStore real = LsmStore.open(dir, Options.forTesting())) {
            KvStore ignoresDeletes = new ForwardingStore(real) {
                @Override
                public void delete(byte[] key) {}
            };
            assertThatThrownBy(() -> OracleModel.run(ops, target(ignoresDeletes)))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("op #2 Get(\"k\")");
        }
    }

    @Test
    void catchesAScanThatIgnoresItsEndBound() throws IOException {
        List<Op> ops = List.of(new Put(utf8("a"), utf8("1")), new Put(utf8("b"), utf8("2")),
                new Scan(null, utf8("b"), 10));
        try (LsmStore real = LsmStore.open(dir, Options.forTesting())) {
            KvStore unbounded = new ForwardingStore(real) {
                @Override
                public KvIterator scan(byte[] start, byte[] end) throws IOException {
                    return super.scan(start, null);
                }
            };
            assertThatThrownBy(() -> OracleModel.run(ops, target(unbounded)))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("op #2 Scan");
        }
    }

    @Test
    void catchesALostBatchInTheFinalScan() throws IOException {
        List<Op> ops = List.of(new Batch(List.of(new Put(utf8("a"), utf8("1")))));
        try (LsmStore real = LsmStore.open(dir, Options.forTesting())) {
            KvStore dropsBatches = new ForwardingStore(real) {
                @Override
                public void write(WriteBatch batch) {}
            };
            assertThatThrownBy(() -> OracleModel.run(ops, target(dropsBatches)))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("final full scan");
        }
    }

    private static Set<Class<?>> opKinds(List<List<Op>> sequences) {
        Set<Class<?>> kinds = new HashSet<>();
        sequences.forEach(seq -> seq.forEach(op -> kinds.add(op.getClass())));
        return kinds;
    }

    private static String hex(String s) {
        return Bytes.hex(utf8(s));
    }

    private static OracleModel.Target target(KvStore store) {
        return new OracleModel.Target() {
            @Override
            public KvStore store() {
                return store;
            }

            @Override
            public void reopen() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void flush() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void compactAll() {
                throw new UnsupportedOperationException();
            }
        };
    }

    /** Delegates every call; tests override one method to plant a bug. */
    private static class ForwardingStore implements KvStore {
        private final KvStore delegate;

        ForwardingStore(KvStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public void put(byte[] key, byte[] value) throws IOException {
            delegate.put(key, value);
        }

        @Override
        public byte[] get(byte[] key) throws IOException {
            return delegate.get(key);
        }

        @Override
        public void delete(byte[] key) throws IOException {
            delegate.delete(key);
        }

        @Override
        public void write(WriteBatch batch) throws IOException {
            delegate.write(batch);
        }

        @Override
        public void write(WriteBatch batch, WriteOptions options) throws IOException {
            delegate.write(batch, options);
        }

        @Override
        public KvIterator scan(byte[] startInclusive, byte[] endExclusive) throws IOException {
            return delegate.scan(startInclusive, endExclusive);
        }

        @Override
        public void syncWal() throws IOException {
            delegate.syncWal();
        }

        @Override
        public Stats stats() {
            return delegate.stats();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
