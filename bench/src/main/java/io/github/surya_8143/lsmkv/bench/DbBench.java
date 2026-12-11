package io.github.surya_8143.lsmkv.bench;

import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import org.HdrHistogram.Histogram;

/**
 * Macro benchmark in the spirit of LevelDB's {@code db_bench}: drives a whole store through a
 * workload and reports throughput and latency percentiles.
 *
 * <pre>
 *   java -cp bench/target/bench.jar io.github.surya_8143.lsmkv.bench.DbBench \
 *        --workload fillrandom --num 100000 --threads 1,4,16 --value-size 100 \
 *        --sync every,periodic,none --dir bench-data --out bench-results/fill.csv
 * </pre>
 *
 * <p>{@code --threads} and {@code --sync} take comma-separated lists; every combination runs. Each
 * run first warms the JIT with a shorter run in a throwaway directory, then measures in a fresh one.
 * Keys are random 16-byte arrays; values are random bytes. Each thread records per-operation latency
 * in its own {@link Histogram}, and the histograms are merged at the end. Results are printed and,
 * with {@code --out}, appended to a CSV file.
 *
 * <p>Workloads: {@code fillrandom} (Phase 2). Read workloads arrive with on-disk tables.
 */
public final class DbBench {

    private static final String CSV_HEADER = "timestamp,store,workload,sync,threads,num,value_size,"
            + "seconds,ops_per_sec,p50_us,p99_us,p999_us,max_us,wal_records,wal_syncs,writes_per_sync";

    /**
     * One benchmark configuration.
     *
     * @param workload the workload name
     * @param sync {@code every}, {@code periodic} or {@code none}
     * @param threads concurrent writer threads
     * @param num total operations across all threads
     * @param valueSize value size in bytes
     * @param baseDir directory under which fresh store directories are created
     */
    record Config(String workload, String sync, int threads, long num, int valueSize, Path baseDir) {}

    /**
     * One run's measurements.
     *
     * @param config what was run
     * @param seconds wall-clock time of the measured phase
     * @param latencyNanos merged per-operation latencies
     * @param walRecords log records written (one per group commit)
     * @param walSyncs log fsyncs
     */
    record Result(Config config, double seconds, Histogram latencyNanos, long walRecords, long walSyncs) {

        double opsPerSecond() {
            return config.num() / seconds;
        }

        double micros(double percentile) {
            return latencyNanos.getValueAtPercentile(percentile) / 1_000.0;
        }
    }

    private DbBench() {}

    /** Entry point; see the class comment for flags. */
    public static void main(String[] args) throws Exception {
        Map<String, String> flags = parseFlags(args);
        String workload = flags.getOrDefault("workload", "fillrandom");
        if (!workload.equals("fillrandom")) {
            throw new IllegalArgumentException("unknown workload " + workload + " (Phase 2 supports fillrandom)");
        }
        long num = Long.parseLong(flags.getOrDefault("num", "100000"));
        int valueSize = Integer.parseInt(flags.getOrDefault("value-size", "100"));
        Path baseDir = Path.of(flags.getOrDefault("dir", "bench-data"));
        Path out = flags.containsKey("out") ? Path.of(flags.get("out")) : null;

        for (String sync : flags.getOrDefault("sync", "every").split(",")) {
            for (String threads : flags.getOrDefault("threads", "1").split(",")) {
                Config config = new Config(workload, sync.trim(), Integer.parseInt(threads.trim()), num, valueSize, baseDir);
                Result result = run(config);
                System.out.println(describe(result));
                if (out != null) {
                    appendCsv(out, result);
                }
            }
        }
    }

    /** Warms up in a throwaway directory, then measures in a fresh one. */
    static Result run(Config config) throws Exception {
        long warmupOps = Math.max(config.threads(), Math.min(config.num() / 10, 20_000));
        Config warmup = new Config(config.workload(), config.sync(), config.threads(), warmupOps,
                config.valueSize(), config.baseDir());
        runOnce(warmup, config.baseDir().resolve("warmup"));
        return runOnce(config, config.baseDir().resolve("run-" + System.nanoTime()));
    }

    private static Result runOnce(Config config, Path dir) throws Exception {
        deleteRecursively(dir);
        Options options = Options.defaults().toBuilder().syncPolicy(syncPolicy(config.sync())).build();
        int threads = config.threads();
        Histogram[] histograms = new Histogram[threads];
        double seconds;
        long walRecords;
        long walSyncs;
        try (LsmStore store = LsmStore.open(dir, options);
             ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                long ops = config.num() / threads + (t < config.num() % threads ? 1 : 0);
                Histogram histogram = new Histogram(Duration.ofMinutes(1).toNanos(), 3);
                histograms[t] = histogram;
                long seed = 42 + t;
                futures.add(pool.submit(() -> {
                    fillRandom(store, ops, config.valueSize(), seed, histogram, start);
                    return null;
                }));
            }
            long began = System.nanoTime();
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
            seconds = (System.nanoTime() - began) / 1e9;
            // Snapshot before close(), which adds its own final sync.
            Stats stats = store.stats();
            walRecords = stats.walRecords();
            walSyncs = stats.walSyncs();
        }
        deleteRecursively(dir);
        Histogram merged = new Histogram(Duration.ofMinutes(1).toNanos(), 3);
        for (Histogram h : histograms) {
            merged.add(h);
        }
        return new Result(config, seconds, merged, walRecords, walSyncs);
    }

    /** Puts {@code ops} random 16-byte keys, timing each put. */
    private static void fillRandom(LsmStore store, long ops, int valueSize, long seed, Histogram latency,
                                   CountDownLatch start) throws Exception {
        SplittableRandom random = new SplittableRandom(seed);
        byte[][] values = new byte[256][valueSize];
        for (byte[] v : values) {
            random.nextBytes(v);
        }
        start.await();
        byte[] key = new byte[16];
        for (long i = 0; i < ops; i++) {
            random.nextBytes(key);
            long t0 = System.nanoTime();
            store.put(key, values[(int) (i & 255)]);
            latency.recordValue(System.nanoTime() - t0);
        }
    }

    private static SyncPolicy syncPolicy(String name) {
        return switch (name) {
            case "every" -> SyncPolicy.EVERY_WRITE;
            case "periodic" -> SyncPolicy.periodic(Duration.ofSeconds(1));
            case "none" -> SyncPolicy.NONE;
            default -> throw new IllegalArgumentException("--sync must be every, periodic or none, got " + name);
        };
    }

    private static String describe(Result r) {
        Config c = r.config();
        return "%-10s sync=%-8s threads=%-2d num=%d value=%dB : %,10.0f ops/s  p50 %8.1f us  p99 %8.1f us  p99.9 %8.1f us  max %9.1f us  (%s writes/fsync)"
                .formatted(c.workload(), c.sync(), c.threads(), c.num(), c.valueSize(), r.opsPerSecond(),
                        r.micros(50), r.micros(99), r.micros(99.9), r.latencyNanos().getMaxValue() / 1_000.0,
                        r.walSyncs() == 0 ? "no" : "%.1f".formatted((double) c.num() / r.walSyncs()));
    }

    private static void appendCsv(Path out, Result r) throws IOException {
        Config c = r.config();
        if (out.getParent() != null) {
            Files.createDirectories(out.getParent());
        }
        StringBuilder csv = new StringBuilder();
        if (!Files.exists(out)) {
            csv.append(CSV_HEADER).append('\n');
        }
        csv.append(String.join(",", Instant.now().toString(), "lsm", c.workload(), c.sync(),
                Integer.toString(c.threads()), Long.toString(c.num()), Integer.toString(c.valueSize()),
                "%.3f".formatted(r.seconds()), "%.0f".formatted(r.opsPerSecond()),
                "%.1f".formatted(r.micros(50)), "%.1f".formatted(r.micros(99)), "%.1f".formatted(r.micros(99.9)),
                "%.1f".formatted(r.latencyNanos().getMaxValue() / 1_000.0),
                Long.toString(r.walRecords()), Long.toString(r.walSyncs()),
                r.walSyncs() == 0 ? "" : "%.1f".formatted((double) c.num() / r.walSyncs())));
        csv.append('\n');
        Files.writeString(out, csv, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private static Map<String, String> parseFlags(String[] args) {
        Map<String, String> flags = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                throw new IllegalArgumentException("expected --flag value pairs, got " + Arrays.toString(args));
            }
            flags.put(args[i].substring(2), args[++i]);
        }
        return flags;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(p);
            }
        }
    }
}
