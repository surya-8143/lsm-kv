package io.github.surya_8143.lsmkv.bench.jmh;

import io.github.surya_8143.lsmkv.memtable.SkipList;
import io.github.surya_8143.lsmkv.memtable.Value;
import java.util.Arrays;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;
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
 * Compares the memtable's hand-written {@link SkipList} with the JDK's {@link TreeMap} (red-black
 * tree) and {@link ConcurrentSkipListMap} on 1M random 16-byte keys, single-threaded. All three use
 * unsigned byte order ({@link Arrays#compareUnsigned}).
 *
 * <ul>
 *   <li>{@code put}: insert all 1M keys, in random order, into an empty structure; reported per
 *       insert. Each measurement iteration is one full fill.</li>
 *   <li>{@code get}: look up existing keys, in a different random order, in a structure holding all
 *       1M keys; reported per lookup.</li>
 * </ul>
 *
 * <p>Run with {@code -gc true}: each {@code put} iteration leaves a 1M-entry structure behind as
 * garbage, and without a GC between iterations later iterations pay for earlier ones (measured:
 * the skip list's put time doubled from the first to the last iteration). On a hybrid Intel CPU, also
 * pin the run to the performance cores so forks don't land on different core types. On Windows:
 * <pre>
 *   cmd /c start "" /b /wait /affinity F java -jar bench/target/bench.jar SkipListBench -gc true
 * </pre>
 */
@State(Scope.Benchmark)
@Fork(value = 3, jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
public class SkipListBench {

    private static final int N = 1_000_000;
    private static final int KEY_BYTES = 16;
    private static final byte[] VALUE = new byte[16];

    /** Which structure to measure. */
    @Param({"SkipList", "TreeMap", "ConcurrentSkipListMap"})
    public String impl;

    private byte[][] keys;
    private byte[][] lookups;
    private SortedStore filled;
    private int next;

    /** The two operations measured, over whichever structure {@link #impl} names. */
    private interface SortedStore {
        void put(byte[] key, byte[] value);

        Object get(byte[] key);
    }

    /** Generates the keys (fixed seed) and builds the structure the {@code get} benchmark reads. */
    @Setup(Level.Trial)
    public void setUp() {
        SplittableRandom random = new SplittableRandom(42);
        keys = new byte[N][];
        for (int i = 0; i < N; i++) {
            keys[i] = new byte[KEY_BYTES];
            random.nextBytes(keys[i]);
        }
        lookups = keys.clone();
        for (int i = N - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            byte[] tmp = lookups[i];
            lookups[i] = lookups[j];
            lookups[j] = tmp;
        }
        filled = newStore();
        for (byte[] key : keys) {
            filled.put(key, VALUE);
        }
    }

    /** Fills an empty structure with all keys; the score is time per insert. */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.NANOSECONDS)
    @OperationsPerInvocation(N)
    @Warmup(iterations = 5)
    @Measurement(iterations = 10)
    public Object put() {
        SortedStore store = newStore();
        for (byte[] key : keys) {
            store.put(key, VALUE);
        }
        return store;
    }

    /** Looks up one existing key; the score is time per lookup. */
    @Benchmark
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.NANOSECONDS)
    @Warmup(iterations = 3, time = 2)
    @Measurement(iterations = 5, time = 2)
    public Object get() {
        byte[] key = lookups[next];
        if (++next == N) {
            next = 0;
        }
        return filled.get(key);
    }

    private SortedStore newStore() {
        return switch (impl) {
            case "SkipList" -> {
                SkipList list = new SkipList(new SplittableRandom(7));
                Value value = Value.put(VALUE);
                yield new SortedStore() {
                    @Override
                    public void put(byte[] key, byte[] ignored) {
                        list.put(key, value);
                    }

                    @Override
                    public Object get(byte[] key) {
                        return list.get(key);
                    }
                };
            }
            case "TreeMap" -> {
                TreeMap<byte[], byte[]> map = new TreeMap<>(Arrays::compareUnsigned);
                yield new SortedStore() {
                    @Override
                    public void put(byte[] key, byte[] value) {
                        map.put(key, value);
                    }

                    @Override
                    public Object get(byte[] key) {
                        return map.get(key);
                    }
                };
            }
            case "ConcurrentSkipListMap" -> {
                ConcurrentSkipListMap<byte[], byte[]> map = new ConcurrentSkipListMap<>(Arrays::compareUnsigned);
                yield new SortedStore() {
                    @Override
                    public void put(byte[] key, byte[] value) {
                        map.put(key, value);
                    }

                    @Override
                    public Object get(byte[] key) {
                        return map.get(key);
                    }
                };
            }
            default -> throw new IllegalArgumentException("unknown impl " + impl);
        };
    }
}
