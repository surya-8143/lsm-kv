package io.github.surya_8143.lsmkv.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class ShardedLruCacheTest {

    @Test
    void blockKeysSpreadEvenlyOverTheShards() {
        ShardedLruCache<BlockKey, byte[]> cache = new ShardedLruCache<>(1L << 30, v -> v.length, null);
        // Realistic keys: a few files, offsets at multiples of a 4 KiB block size.
        for (long file = 1; file <= 4; file++) {
            for (long block = 0; block < 400; block++) {
                cache.put(new BlockKey(file, block * 4096), new byte[1]);
            }
        }
        int[] sizes = cache.shardSizes();
        assertThat(sizes).hasSize(ShardedLruCache.SHARDS);
        for (int size : sizes) {
            assertThat(size).as("each shard holds about 1600/16 = 100").isBetween(60, 140);
        }
    }

    @Test
    void smallCachesUseFewerShardsSoEachCanHoldABlock() {
        assertThat(ShardedLruCache.shardsFor(64L << 20, 64 * 1024)).isEqualTo(16);
        assertThat(ShardedLruCache.shardsFor(256 * 1024, 64 * 1024)).isEqualTo(4);
        assertThat(ShardedLruCache.shardsFor(64 * 1024, 64 * 1024)).isEqualTo(1);
        assertThat(ShardedLruCache.shardsFor(2 * 1024, 64 * 1024)).isEqualTo(1);

        ShardedLruCache<BlockKey, byte[]> tiny = new ShardedLruCache<>(2 * 1024, 1, v -> v.length, null);
        tiny.put(new BlockKey(1, 0), new byte[300]);
        assertThat(tiny.get(new BlockKey(1, 0))).as("one shard can hold a block").isNotNull();
    }

    @Test
    void theTotalWeightStaysWithinCapacity() {
        ShardedLruCache<BlockKey, byte[]> cache = new ShardedLruCache<>(16 * 1024, v -> v.length, null);
        for (long i = 0; i < 10_000; i++) {
            cache.put(new BlockKey(1, i * 4096), new byte[256]);
        }
        assertThat(cache.weight()).isLessThanOrEqualTo(16 * 1024);
        assertThat(cache.evictions()).isPositive();
    }

    @Test
    void survivesConcurrentUseAndKeepsCountsConsistent() throws Exception {
        AtomicLong evictions = new AtomicLong();
        ShardedLruCache<BlockKey, byte[]> cache = new ShardedLruCache<>(64 * 1024, v -> v.length, evictions::incrementAndGet);
        AtomicLong gets = new AtomicLong();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                long seed = t;
                futures.add(pool.submit(() -> {
                    SplittableRandom random = new SplittableRandom(seed);
                    for (int i = 0; i < 20_000; i++) {
                        BlockKey key = new BlockKey(random.nextInt(4), random.nextInt(1_000) * 4096L);
                        if (random.nextBoolean()) {
                            cache.get(key);
                            gets.incrementAndGet();
                        } else {
                            cache.put(key, new byte[64 + random.nextInt(512)]);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get(1, TimeUnit.MINUTES);
            }
        }
        assertThat(cache.hits() + cache.misses()).isEqualTo(gets.get());
        assertThat(cache.weight()).isLessThanOrEqualTo(64 * 1024);
        assertThat(cache.evictions()).isEqualTo(evictions.get());
    }
}
