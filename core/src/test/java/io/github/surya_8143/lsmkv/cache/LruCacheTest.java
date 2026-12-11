package io.github.surya_8143.lsmkv.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

class LruCacheTest {

    @Test
    void aMissThenAHit() {
        LruCache<String, String> cache = new LruCache<>(10, v -> 1, null);
        assertThat(cache.get("a")).isNull();
        cache.put("a", "1");
        assertThat(cache.get("a")).isEqualTo("1");
        assertThat(cache.hits()).isEqualTo(1);
        assertThat(cache.misses()).isEqualTo(1);
    }

    @Test
    void evictsTheLeastRecentlyUsedEntry() {
        AtomicInteger evicted = new AtomicInteger();
        LruCache<String, String> cache = new LruCache<>(3, v -> 1, evicted::incrementAndGet);
        cache.put("a", "1");
        cache.put("b", "2");
        cache.put("c", "3");
        cache.get("a");
        cache.put("d", "4");
        assertThat(cache.get("b")).as("b was least recently used").isNull();
        assertThat(cache.keysMostRecentFirst()).containsExactly("d", "a", "c");
        assertThat(cache.evictions()).isEqualTo(1);
        assertThat(evicted.get()).isEqualTo(1);
    }

    @Test
    void capacityIsMeasuredInWeightNotEntries() {
        LruCache<String, byte[]> cache = new LruCache<>(100, v -> v.length, null);
        cache.put("a", new byte[30]);
        cache.put("b", new byte[30]);
        cache.put("c", new byte[30]);
        assertThat(cache.weight()).isEqualTo(90);
        cache.put("d", new byte[60]);
        assertThat(cache.keysMostRecentFirst()).as("two evictions make room for 60").containsExactly("d", "c");
        assertThat(cache.weight()).isEqualTo(90);
    }

    @Test
    void anEntryHeavierThanTheWholeCacheIsNotCached() {
        LruCache<String, byte[]> cache = new LruCache<>(100, v -> v.length, null);
        cache.put("a", new byte[10]);
        cache.put("a", new byte[101]);
        assertThat(cache.get("a")).as("the old value is dropped too").isNull();
        assertThat(cache.weight()).isZero();
    }

    @Test
    void replacingAValueUpdatesTheWeightAndRemoveFreesIt() {
        LruCache<String, byte[]> cache = new LruCache<>(100, v -> v.length, null);
        cache.put("a", new byte[10]);
        cache.put("a", new byte[40]);
        assertThat(cache.weight()).isEqualTo(40);
        assertThat(cache.size()).isEqualTo(1);
        cache.remove("a");
        assertThat(cache.weight()).isZero();
        assertThat(cache.size()).isZero();
    }

    @Property
    void behavesLikeAnAccessOrderedLinkedHashMap(@ForAll("operations") List<int[]> ops,
                                                @ForAll @IntRange(min = 1, max = 8) int capacity) {
        LruCache<Integer, Integer> cache = new LruCache<>(capacity, v -> 1, null);
        Map<Integer, Integer> model = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Integer, Integer> eldest) {
                return size() > capacity;
            }
        };
        for (int[] op : ops) {
            int key = op[1];
            switch (op[0]) {
                case 0 -> assertThat(cache.get(key)).isEqualTo(model.get(key));
                case 1 -> {
                    cache.put(key, op[2]);
                    model.put(key, op[2]);
                }
                default -> {
                    cache.remove(key);
                    model.remove(key);
                }
            }
        }
        List<Integer> leastRecentFirst = new ArrayList<>(model.keySet());
        assertThat(cache.keysMostRecentFirst()).containsExactlyElementsOf(leastRecentFirst.reversed());
        assertThat(cache.weight()).isEqualTo(model.size());
    }

    /** Each op is {kind, key, value}: kind 0 get, 1 put, 2 remove. */
    @Provide
    Arbitrary<List<int[]>> operations() {
        return Combinators.combine(
                        Arbitraries.frequency(Tuple.of(5, 0), Tuple.of(5, 1), Tuple.of(1, 2)),
                        Arbitraries.integers().between(0, 12),
                        Arbitraries.integers().between(0, 1000))
                .as((kind, key, value) -> new int[] {kind, key, value})
                .list().ofMaxSize(200);
    }
}
