package io.github.surya_8143.lsmkv.bench.jmh;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.bloom.BloomFilter;
import io.github.surya_8143.lsmkv.bloom.BloomFilterBuilder;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Cost of one Bloom filter probe on a 1M-key, 10 bits/key filter (1.2 MiB, larger than L2), for keys
 * that are present (all k bits checked) and absent (usually stops at the first unset bit).
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(2)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class BloomBench {

    private static final int KEYS = 1_000_000;

    /** Whether probes use keys that were added. */
    @Param({"true", "false"})
    public boolean present;

    private BloomFilter filter;
    private byte[][] probes;
    private int next;

    /** Builds the filter and the probe keys (fixed seed). */
    @Setup(Level.Trial)
    public void setUp() throws CorruptionException {
        SplittableRandom random = new SplittableRandom(3);
        BloomFilterBuilder builder = new BloomFilterBuilder();
        byte[][] added = new byte[KEYS][16];
        for (byte[] key : added) {
            random.nextBytes(key);
            builder.add(key);
        }
        filter = BloomFilter.decode(builder.build(10));
        probes = new byte[65_536][];
        for (int i = 0; i < probes.length; i++) {
            if (present) {
                probes[i] = added[random.nextInt(KEYS)];
            } else {
                probes[i] = new byte[16];
                random.nextBytes(probes[i]);
            }
        }
    }

    /** Probes one key. */
    @Benchmark
    public boolean mightContain() {
        byte[] key = probes[next];
        next = (next + 1) & (probes.length - 1);
        return filter.mightContain(key);
    }
}
