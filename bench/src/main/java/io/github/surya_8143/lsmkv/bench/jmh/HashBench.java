package io.github.surya_8143.lsmkv.bench.jmh;

import io.github.surya_8143.lsmkv.util.Murmur3;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** Throughput of the hand-written 128-bit Murmur3 at typical key sizes. */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(2)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class HashBench {

    /** Input size in bytes. */
    @Param({"16", "100", "1024"})
    public int size;

    private byte[][] inputs;
    private int next;

    /** Creates 1,024 random inputs to rotate through. */
    @Setup
    public void setUp() {
        SplittableRandom random = new SplittableRandom(1);
        inputs = new byte[1024][size];
        for (byte[] input : inputs) {
            random.nextBytes(input);
        }
    }

    /** Hashes one input. */
    @Benchmark
    public long[] murmur3() {
        byte[] input = inputs[next];
        next = (next + 1) & 1023;
        return Murmur3.hash128(input, 0);
    }
}
