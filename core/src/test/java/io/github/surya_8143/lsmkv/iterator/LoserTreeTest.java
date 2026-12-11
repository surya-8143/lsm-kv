package io.github.surya_8143.lsmkv.iterator;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.iterator.MergingIterator.Strategy;
import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LoserTreeTest {

    @ParameterizedTest(name = "k = {0}")
    @ValueSource(ints = {1, 2, 3, 5, 8, 13, 64})
    void bothStrategiesMergeIdentically(int k) throws IOException {
        List<MemTable> sources = randomSources(k, 2_000, k);
        assertThat(drain(sources, Strategy.LOSER_TREE)).containsExactlyElementsOf(drain(sources, Strategy.HEAP));
    }

    @ParameterizedTest(name = "k = {0}")
    @ValueSource(ints = {8, 16, 64})
    void theLoserTreeNeedsAboutHalfTheComparisonsOfTheHeap(int k) throws IOException {
        List<MemTable> sources = randomSources(k, 20_000, 7);
        double heap = comparisonsPerAdvance(sources, Strategy.HEAP);
        double loser = comparisonsPerAdvance(sources, Strategy.LOSER_TREE);
        double log2k = Math.log(k) / Math.log(2);
        System.out.printf("LoserTreeTest: k = %d: heap %.2f, loser tree %.2f comparisons per child advance (log2 k = %.0f)%n",
                k, heap, loser, log2k);
        assertThat(loser).as("about log2 k per advance").isLessThanOrEqualTo(log2k + 0.5);
        assertThat(heap).as("the heap does noticeably more").isGreaterThan(loser * 1.4);
    }

    /**
     * Comparisons divided by child advances. Every entry of every source is consumed exactly once,
     * including the shadowed duplicates, so the number of advances is the total number of entries.
     */
    private static double comparisonsPerAdvance(List<MemTable> sources, Strategy strategy) throws IOException {
        List<InternalIterator> children = new ArrayList<>();
        long advances = 0;
        for (MemTable source : sources) {
            children.add(source.iterator());
            advances += source.size();
        }
        try (MergingIterator it = new MergingIterator(children, strategy)) {
            it.seekToFirst();
            long setup = it.comparisons();
            for (; it.isValid(); it.next()) {
                // Consume everything.
            }
            return (double) (it.comparisons() - setup) / advances;
        }
    }

    private static List<String> drain(List<MemTable> sources, Strategy strategy) throws IOException {
        List<InternalIterator> children = new ArrayList<>();
        sources.forEach(s -> children.add(s.iterator()));
        List<String> out = new ArrayList<>();
        try (MergingIterator it = new MergingIterator(children, strategy)) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                out.add(Bytes.hex(it.key()) + "=" + it.value());
            }
            it.seek(utf8("5"));
            out.add("after seek: " + (it.isValid() ? Bytes.hex(it.key()) + "=" + it.value() : "none"));
        }
        return out;
    }

    /** k sources of random keys from a shared space, so many keys appear in several sources. */
    private static List<MemTable> randomSources(int k, int keysPerSource, long seed) {
        SplittableRandom random = new SplittableRandom(seed);
        List<MemTable> sources = new ArrayList<>();
        for (int s = 0; s < k; s++) {
            MemTable table = new MemTable();
            for (int i = 0; i < keysPerSource; i++) {
                byte[] key = utf8(Integer.toString(random.nextInt(keysPerSource * 4)));
                if (random.nextInt(10) == 0) {
                    table.delete(key);
                } else {
                    table.put(key, utf8("s" + s));
                }
            }
            sources.add(table);
        }
        return sources;
    }
}
