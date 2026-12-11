package io.github.surya_8143.lsmkv.bench.jmh;

import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.iterator.MergingIterator;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * k-way merge: binary heap vs loser tree. {@value #TOTAL} random 16-byte keys are dealt round-robin
 * into {@code k} sorted in-memory sources and merged; the score is time per merged entry.
 *
 * <p>Run: {@code java -jar bench/target/bench.jar MergeBench} (pin it to the performance cores; see
 * docs/BENCHMARKS.md).
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(value = 2, jvmArgsAppend = {"-Xms2g", "-Xmx2g"})
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class MergeBench {

    private static final int TOTAL = 262_144;
    private static final Value VALUE = Value.put(new byte[8]);

    /** Number of sources merged. */
    @Param({"2", "4", "8", "16", "32", "64"})
    public int k;

    /** Heap or loser tree. */
    @Param({"HEAP", "LOSER_TREE"})
    public MergingIterator.Strategy strategy;

    private byte[][][] sources;

    /** Builds the sorted sources (fixed seed). */
    @Setup(Level.Trial)
    public void setUp() {
        SplittableRandom random = new SplittableRandom(42);
        List<List<byte[]>> lists = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            lists.add(new ArrayList<>());
        }
        for (int i = 0; i < TOTAL; i++) {
            byte[] key = new byte[16];
            random.nextBytes(key);
            lists.get(i % k).add(key);
        }
        sources = new byte[k][][];
        for (int i = 0; i < k; i++) {
            sources[i] = lists.get(i).toArray(new byte[0][]);
            Arrays.sort(sources[i], Bytes.COMPARATOR);
        }
    }

    /** Merges every source; the score is per merged entry. */
    @Benchmark
    @OperationsPerInvocation(TOTAL)
    public long merge() throws IOException {
        List<InternalIterator> children = new ArrayList<>(k);
        for (byte[][] source : sources) {
            children.add(new ArrayIterator(source));
        }
        long count = 0;
        try (MergingIterator it = new MergingIterator(children, strategy)) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                count++;
            }
        }
        return count;
    }

    /** A cursor over a sorted array, so the benchmark measures the merge and not a data structure. */
    private static final class ArrayIterator implements InternalIterator {
        private final byte[][] keys;
        private int position;

        ArrayIterator(byte[][] keys) {
            this.keys = keys;
            this.position = keys.length;
        }

        @Override
        public boolean isValid() {
            return position < keys.length;
        }

        @Override
        public void seekToFirst() {
            position = 0;
        }

        @Override
        public void seek(byte[] target) {
            int i = Arrays.binarySearch(keys, target, Bytes.COMPARATOR);
            position = i >= 0 ? i : -i - 1;
        }

        @Override
        public void next() {
            position++;
        }

        @Override
        public byte[] key() {
            return keys[position];
        }

        @Override
        public Value value() {
            return VALUE;
        }

        @Override
        public void close() {}
    }
}
