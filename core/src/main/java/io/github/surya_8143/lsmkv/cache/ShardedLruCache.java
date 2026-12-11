package io.github.surya_8143.lsmkv.cache;

import java.util.ArrayList;
import java.util.List;
import java.util.function.ToLongFunction;

/**
 * Up to {@value #SHARDS} independent {@link LruCache}s, each with an equal share of the capacity,
 * picked by key hash. Concurrent readers mostly touch different shards, so they rarely wait for the
 * same lock. Recency is tracked per shard, an approximation of global LRU that every sharded cache
 * accepts.
 *
 * <p>A shard can't hold an entry heavier than its share, so a small cache must not be split too far:
 * {@link #shardsFor} picks the most shards (a power of two, at most 16) that still leaves each one a
 * minimum size.
 *
 * @param <K> key type
 * @param <V> value type
 */
public final class ShardedLruCache<K, V> {

    /** The maximum number of shards. */
    public static final int SHARDS = 16;

    private final List<LruCache<K, V>> shards;
    private final int mask;

    /** Creates a cache of {@code capacity} total weight split over {@value #SHARDS} shards. */
    public ShardedLruCache(long capacity, ToLongFunction<? super V> weigher, Runnable onEviction) {
        this(capacity, SHARDS, weigher, onEviction);
    }

    /**
     * Creates a cache of {@code capacity} total weight split over {@code shardCount} shards.
     *
     * @param shardCount a power of two from 1 to {@value #SHARDS}
     */
    public ShardedLruCache(long capacity, int shardCount, ToLongFunction<? super V> weigher, Runnable onEviction) {
        if (shardCount < 1 || shardCount > SHARDS || Integer.bitCount(shardCount) != 1) {
            throw new IllegalArgumentException("shardCount must be a power of two in [1, 16], got " + shardCount);
        }
        this.shards = new ArrayList<>(shardCount);
        this.mask = shardCount - 1;
        long perShard = Math.max(1, capacity / shardCount);
        for (int i = 0; i < shardCount; i++) {
            shards.add(new LruCache<>(perShard, weigher, onEviction));
        }
    }

    /** Returns the most shards (power of two, at most 16) that give each at least {@code minPerShard}. */
    public static int shardsFor(long capacity, long minPerShard) {
        int shards = SHARDS;
        while (shards > 1 && capacity / shards < minPerShard) {
            shards >>>= 1;
        }
        return shards;
    }

    /** See {@link LruCache#get}. */
    public V get(K key) {
        return shard(key).get(key);
    }

    /** See {@link LruCache#put}. */
    public void put(K key, V value) {
        shard(key).put(key, value);
    }

    /** See {@link LruCache#remove}. */
    public V remove(K key) {
        return shard(key).remove(key);
    }

    /** Returns the total weight across shards. */
    public long weight() {
        return shards.stream().mapToLong(LruCache::weight).sum();
    }

    /** Returns the total hits across shards. */
    public long hits() {
        return shards.stream().mapToLong(LruCache::hits).sum();
    }

    /** Returns the total misses across shards. */
    public long misses() {
        return shards.stream().mapToLong(LruCache::misses).sum();
    }

    /** Returns the total evictions across shards. */
    public long evictions() {
        return shards.stream().mapToLong(LruCache::evictions).sum();
    }

    /** Returns the number of entries in each shard. For tests. */
    int[] shardSizes() {
        return shards.stream().mapToInt(LruCache::size).toArray();
    }

    private LruCache<K, V> shard(K key) {
        int h = key.hashCode();
        h ^= h >>> 16;
        return shards.get(h & mask);
    }
}
