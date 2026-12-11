package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.sstable.TableBuilder;
import io.github.surya_8143.lsmkv.sstable.TableReader;
import io.github.surya_8143.lsmkv.testkit.CountingEnv;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Bloom filters let a lookup for an absent key skip a table without reading any of its data blocks. */
class BloomReadTest {

    @TempDir
    Path dir;

    @Test
    void absentKeysReadNoDataBlocksWhenTablesHaveFilters() throws IOException {
        CountingEnv env = new CountingEnv();
        Options options = Options.forTesting().toBuilder().env(env).blockCacheBytes(0).build();
        fill(options);
        try (LsmStore store = LsmStore.open(dir, options)) {
            long readsAfterOpen = env.randomReads();
            for (int i = 0; i < 1_000; i++) {
                assertThat(store.get(absent(i))).isNull();
            }
            Stats stats = store.stats();
            System.out.printf("BloomReadTest: %d absent gets -> %d bloom checks, %d negatives, %d false positives, %d block reads%n",
                    1_000, stats.bloomChecks(), stats.bloomNegatives(), stats.bloomFalsePositives(), stats.blockReads());
            // A few false positives (about 1% per table checked) may each cost one block read.
            assertThat(env.randomReads() - readsAfterOpen).as("data block reads").isEqualTo(stats.blockReads());
            assertThat(stats.blockReads()).isLessThanOrEqualTo(stats.bloomFalsePositives());
            assertThat(stats.bloomNegatives()).isGreaterThan(stats.bloomChecks() * 95 / 100);
        }
    }

    @Test
    void withoutFiltersEveryCandidateTableCostsABlockRead() throws IOException {
        CountingEnv env = new CountingEnv();
        Options options = Options.forTesting().toBuilder().env(env).blockCacheBytes(0).bloomBitsPerKey(0).build();
        fill(options);
        try (LsmStore store = LsmStore.open(dir, options)) {
            long readsAfterOpen = env.randomReads();
            for (int i = 0; i < 1_000; i++) {
                assertThat(store.get(absent(i))).isNull();
            }
            assertThat(store.stats().bloomChecks()).isZero();
            // One block for every table whose range covers the key; a few keys fall in the gaps between tables.
            assertThat(env.randomReads() - readsAfterOpen).as("data block reads").isGreaterThan(900);
        }
    }

    @Test
    void tombstonesAreInTheFilterSoTheyKeepShadowingOlderValues() throws IOException {
        Options options = Options.forTesting();
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("k"), utf8("old"));
            store.flushForTesting();
            store.delete(utf8("k"));
            store.flushForTesting();
            // If the newer table's filter left out its tombstone, the read would skip that table
            // and find "old" in the older one.
            assertThat(store.get(utf8("k"))).isNull();
        }
    }

    @Test
    void zeroBitsPerKeyWritesNoFilterBlock() throws IOException {
        Path path = dir.resolve("000001.sst");
        TableBuilder builder = TableBuilder.create(new CountingEnv(), path, 1,
                Options.forTesting().toBuilder().bloomBitsPerKey(0).build());
        builder.add(utf8("a"), Value.put(utf8("1")));
        builder.finish();
        try (TableReader table = TableReader.open(new CountingEnv(), path, 1)) {
            assertThat(table.footer().bloomLength()).isZero();
            assertThat(table.footer().bloomOffset()).isEqualTo(table.footer().indexOffset());
            assertThat(table.hasFilter()).isFalse();
        }
    }

    private void fill(Options options) throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 2_000; i++) {
                store.put(present(i), utf8("value-" + i));
            }
        }
    }

    /** Present keys are even, absent keys odd, so absent keys fall inside every table's key range. */
    private static byte[] present(int i) {
        return utf8("key%06d".formatted(2 * i));
    }

    private static byte[] absent(int i) {
        return utf8("key%06d".formatted(2 * (i % 2_000) + 1));
    }
}
