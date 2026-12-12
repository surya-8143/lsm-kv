package io.github.surya_8143.lsmkv.bench.jmh;

import io.github.surya_8143.lsmkv.memtable.MemTable;
import java.util.SplittableRandom;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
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
 * Memtable read scaling: 1, 4 or 8 reader threads look up random keys in a 100,000-key
 * {@link MemTable} while one writer thread overwrites random keys. Each group's score is the
 * throughput of its readers (summed) and of its writer.
 *
 * <ul>
 *   <li>{@code locked}: every read takes the read lock of a {@link ReentrantReadWriteLock} and every
 *       write the write lock, as the store did up to Phase 5.4.</li>
 *   <li>{@code lockFree}: no lock; the skip list's readers follow volatile pointers while the single
 *       writer publishes nodes and values (Phase 5.4).</li>
 * </ul>
 *
 * <p>The writer overwrites existing keys so the structure, and therefore the cost of a lookup, stays
 * the same during the run. On a hybrid CPU the 9 threads of the largest group land on both core
 * types; compare the variants within one run rather than across machines. Run with:
 * <pre>
 *   java -jar bench/target/bench.jar MemTableReadScalingBench
 * </pre>
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(value = 2, jvmArgsAppend = {"-Xms2g", "-Xmx2g"})
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
public class MemTableReadScalingBench {

    private static final int N = 100_000;
    private static final int KEY_BYTES = 16;
    private static final byte[] VALUE = new byte[16];

    /** How readers and the writer coordinate. */
    @Param({"locked", "lockFree"})
    public String sync;

    private byte[][] keys;
    private MemTable table;
    private boolean locked;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** Fills the table with {@value #N} random keys (fixed seed). */
    @Setup(Level.Trial)
    public void setUp() {
        locked = switch (sync) {
            case "locked" -> true;
            case "lockFree" -> false;
            default -> throw new IllegalArgumentException("unknown sync " + sync);
        };
        SplittableRandom random = new SplittableRandom(42);
        keys = new byte[N][];
        table = new MemTable();
        for (int i = 0; i < N; i++) {
            keys[i] = new byte[KEY_BYTES];
            random.nextBytes(keys[i]);
            table.put(keys[i], VALUE);
        }
    }

    private Object read() {
        byte[] key = keys[ThreadLocalRandom.current().nextInt(N)];
        if (!locked) {
            return table.get(key);
        }
        lock.readLock().lock();
        try {
            return table.get(key);
        } finally {
            lock.readLock().unlock();
        }
    }

    private void write() {
        byte[] key = keys[ThreadLocalRandom.current().nextInt(N)];
        if (!locked) {
            table.put(key, VALUE);
            return;
        }
        lock.writeLock().lock();
        try {
            table.put(key, VALUE);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** One reader. */
    @Benchmark
    @Group("readers1")
    @GroupThreads(1)
    public Object readers1Get() {
        return read();
    }

    /** The writer alongside one reader. */
    @Benchmark
    @Group("readers1")
    @GroupThreads(1)
    public void readers1Put() {
        write();
    }

    /** Four readers. */
    @Benchmark
    @Group("readers4")
    @GroupThreads(4)
    public Object readers4Get() {
        return read();
    }

    /** The writer alongside four readers. */
    @Benchmark
    @Group("readers4")
    @GroupThreads(1)
    public void readers4Put() {
        write();
    }

    /** Eight readers. */
    @Benchmark
    @Group("readers8")
    @GroupThreads(8)
    public Object readers8Get() {
        return read();
    }

    /** The writer alongside eight readers. */
    @Benchmark
    @Group("readers8")
    @GroupThreads(1)
    public void readers8Put() {
        write();
    }
}
