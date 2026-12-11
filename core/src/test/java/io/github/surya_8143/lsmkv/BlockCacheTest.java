package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.CountingEnv;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The block cache serves repeated reads of the same block from memory. */
class BlockCacheTest {

    @TempDir
    Path dir;

    @Test
    void repeatedReadsOfAHotKeyHitTheCache() throws IOException {
        CountingEnv env = new CountingEnv();
        Options options = Options.forTesting().toBuilder().env(env).build();
        fill(options);
        try (LsmStore store = LsmStore.open(dir, options)) {
            long before = env.randomReads();
            for (int i = 0; i < 100; i++) {
                assertThat(store.get(utf8("key000100"))).isEqualTo(utf8("value-100"));
            }
            Stats stats = store.stats();
            assertThat(env.randomReads() - before).as("one disk read, then cache hits").isEqualTo(1);
            assertThat(stats.cacheMisses()).isEqualTo(1);
            assertThat(stats.cacheHits()).isEqualTo(99);
            assertThat(stats.blockReads()).isEqualTo(1);
        }
    }

    @Test
    void withTheCacheDisabledEveryReadGoesToDisk() throws IOException {
        CountingEnv env = new CountingEnv();
        Options options = Options.forTesting().toBuilder().env(env).blockCacheBytes(0).build();
        fill(options);
        try (LsmStore store = LsmStore.open(dir, options)) {
            long before = env.randomReads();
            for (int i = 0; i < 100; i++) {
                store.get(utf8("key000100"));
            }
            assertThat(env.randomReads() - before).isEqualTo(100);
            assertThat(store.stats().cacheHits() + store.stats().cacheMisses()).isZero();
        }
    }

    @Test
    void aSmallCacheEvictsAndStillServesCorrectData() throws IOException {
        Options options = Options.forTesting().toBuilder().blockCacheBytes(2 * 1024).build();
        fill(options);
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int round = 0; round < 3; round++) {
                for (int i = 0; i < 500; i += 7) {
                    assertThat(store.get(utf8("key%06d".formatted(i)))).isEqualTo(utf8("value-" + i));
                }
            }
            assertThat(store.stats().cacheEvictions()).isPositive();
        }
    }

    private void fill(Options options) throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 500; i++) {
                store.put(utf8("key%06d".formatted(i)), utf8("value-" + i));
            }
        }
    }
}
