package io.github.surya_8143.lsmkv.bench;

import io.github.surya_8143.lsmkv.CompactionStyle;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.SpaceUsage;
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
import java.util.Locale;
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
 * workload and reports throughput, latency percentiles and I/O per operation.
 *
 * <pre>
 *   java -cp bench/target/bench.jar io.github.surya_8143.lsmkv.bench.DbBench \
 *        --workload readrandom,readmissing --num 1000000 --reads 200000 --threads 1 \
 *        --value-size 100 --sync none --bloom-bits 10 --cache-mb 64 --block-size 4096 \
 *        --restart-interval 16 --compaction leveled,universal --dir bench-data --out bench-results/reads.csv
 * </pre>
 *
 * <p>Every flag except {@code --num}, {@code --reads}, {@code --value-size}, {@code --dir} and
 * {@code --out} takes a comma-separated list; every combination runs, back to back in one JVM, each in a
 * fresh directory.
 *
 * <ul>
 *   <li>{@code fillrandom}: {@code --num} puts of random 16-byte keys (timed).</li>
 *   <li>Read workloads first fill {@code --num} keys (untimed, {@code sync none}, random order) and
 *       reopen the store, so the memtable is flushed and the block cache is cold, wait until
 *       background compaction has settled, then warm up with 10% of {@code --reads} and measure
 *       {@code --reads} operations:
 *     <ul>
 *       <li>{@code readrandom}: present keys, uniformly at random.</li>
 *       <li>{@code readmissing}: absent keys that fall inside the key range.</li>
 *       <li>{@code readhot}: 90% of reads go to 1% of the keys.</li>
 *       <li>{@code scan100}: read 100 consecutive entries from a random start.</li>
 *       <li>{@code overwrite}: puts of random present keys, with {@code --sync}; this is the workload
 *           where compaction styles differ in space amplification, since every put shadows an
 *           older version.</li>
 *     </ul></li>
 * </ul>
 *
 * <p>Write amplification is measured over the timed phase; space amplification is a full merge of the
 * tables right after it (see {@link SpaceUsage}).
 *
 * Keys are {@code k%015d} of even numbers; absent keys use odd numbers, so they sort between present
 * ones. Per-thread latency histograms are merged at the end. Results are printed and, with
 * {@code --out}, appended to a CSV file.
 */
public final class DbBench {

    private static final String CSV_HEADER = "timestamp,store,workload,sync,threads,num,value_size,bloom_bits,cache_mb,"
            + "block_size,restart_interval,seconds,ops_per_sec,p50_us,p99_us,p999_us,max_us,wal_records,wal_syncs,"
            + "writes_per_sync,block_reads_per_op,cache_hit_pct,bloom_negatives_per_op,table_bytes,write_amp,write_amp_no_wal,"
            + "space_amp,compaction,bloom_checks_per_op";

    /**
     * One benchmark configuration.
     *
     * @param workload the workload name
     * @param sync {@code every}, {@code periodic} or {@code none} (fill phase of read workloads: none)
     * @param threads concurrent client threads
     * @param num keys written (fill workloads) or present in the store (read workloads)
     * @param reads measured operations of a read workload
     * @param valueSize value size in bytes
     * @param bloomBits Bloom filter bits per key; 0 disables filters
     * @param cacheMb block cache size in MiB; 0 disables the cache
     * @param blockSize table block size in bytes
     * @param restartInterval keys between restart points
     * @param compaction the compaction style
     * @param baseDir directory under which fresh store directories are created
     */
    record Config(String workload, String sync, int threads, long num, long reads, int valueSize, int bloomBits,
                  int cacheMb, int blockSize, int restartInterval, CompactionStyle compaction, Path baseDir) {

        Options options(SyncPolicy policy) {
            return Options.defaults().toBuilder().syncPolicy(policy).bloomBitsPerKey(bloomBits)
                    .blockCacheBytes((long) cacheMb << 20).blockSize(blockSize).blockRestartInterval(restartInterval)
                    .compactionStyle(compaction).build();
        }

        boolean isRead() {
            return !workload.startsWith("fill") && !isOverwrite();
        }

        boolean isOverwrite() {
            return workload.equals("overwrite");
        }

        long ops() {
            return isRead() || isOverwrite() ? reads : num;
        }
    }

    /**
     * One run's measurements.
     *
     * @param config what was run
     * @param seconds wall-clock time of the measured phase
     * @param latencyNanos merged per-operation latencies
     * @param stats the store's counters during the measured phase
     * @param tableBytes total size of the table files after the run
     * @param space the tables' space usage after the run (a full merge, outside the timed phase)
     */
    record Result(Config config, double seconds, Histogram latencyNanos, Map<String, Long> stats, long tableBytes,
                  SpaceUsage space) {

        /**
         * Bytes written to disk during the measured phase (log if {@code withWal}, flushed tables,
         * compaction outputs) per user byte; {@code NaN} for read workloads.
         */
        double writeAmplification(boolean withWal) {
            long user = stats.getOrDefault("user_bytes", 0L);
            long written = stats.getOrDefault("flush_bytes", 0L) + (withWal ? stats.getOrDefault("wal_bytes", 0L) : 0L);
            for (Map.Entry<String, Long> e : stats.entrySet()) {
                if (e.getKey().startsWith("compaction_written_bytes_l")) {
                    written += e.getValue();
                }
            }
            return user == 0 ? Double.NaN : (double) written / user;
        }

        double opsPerSecond() {
            return config.ops() / seconds;
        }

        double micros(double percentile) {
            return latencyNanos.getValueAtPercentile(percentile) / 1_000.0;
        }

        double perOp(String counter) {
            return (double) stats.getOrDefault(counter, 0L) / config.ops();
        }

        double cacheHitPercent() {
            long hits = stats.getOrDefault("cache_hits", 0L);
            long total = hits + stats.getOrDefault("cache_misses", 0L);
            return total == 0 ? Double.NaN : 100.0 * hits / total;
        }
    }

    /** A measured operation, run by one client thread. */
    @FunctionalInterface
    private interface Operation {
        void run(LsmStore store, SplittableRandom random, long index) throws IOException;
    }

    private DbBench() {}

    /** Entry point; see the class comment for flags. */
    public static void main(String[] args) throws Exception {
        Map<String, String> flags = parseFlags(args);
        long num = Long.parseLong(flags.getOrDefault("num", "100000"));
        long reads = Long.parseLong(flags.getOrDefault("reads", Long.toString(num)));
        int valueSize = Integer.parseInt(flags.getOrDefault("value-size", "100"));
        Path baseDir = Path.of(flags.getOrDefault("dir", "bench-data"));
        Path out = flags.containsKey("out") ? Path.of(flags.get("out")) : null;

        // Every combination runs in this JVM, back to back, so compared configurations share the same
        // machine state; runs from different sessions on a laptop can differ by 2x.
        List<Config> configs = new ArrayList<>();
        for (String workload : list(flags, "workload", "fillrandom")) {
            for (String sync : list(flags, "sync", "every")) {
                for (String bloom : list(flags, "bloom-bits", "10")) {
                    for (String cache : list(flags, "cache-mb", "64")) {
                        for (String blockSize : list(flags, "block-size", "4096")) {
                            for (String restart : list(flags, "restart-interval", "16")) {
                                for (String threads : list(flags, "threads", "1")) {
                                    for (String style : list(flags, "compaction", "leveled")) {
                                        configs.add(new Config(workload, sync, Integer.parseInt(threads), num, reads,
                                                valueSize, Integer.parseInt(bloom), Integer.parseInt(cache),
                                                Integer.parseInt(blockSize), Integer.parseInt(restart),
                                                CompactionStyle.valueOf(style.toUpperCase(Locale.ROOT)), baseDir));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        for (Config config : configs) {
            Result result = run(config);
            System.out.println(describe(result));
            if (out != null) {
                appendCsv(out, result);
            }
        }
    }

    static Result run(Config config) throws Exception {
        Path dir = config.baseDir().resolve("run-" + System.nanoTime());
        try {
            return config.isOverwrite() ? runOverwrite(config, dir) : config.isRead() ? runRead(config, dir) : runFill(config, dir);
        } finally {
            deleteRecursively(dir);
        }
    }

    /** Warm-up in a throwaway directory, then measured puts in a fresh one. */
    private static Result runFill(Config config, Path dir) throws Exception {
        Path warmupDir = config.baseDir().resolve("warmup-" + System.nanoTime());
        try (LsmStore warmup = LsmStore.open(warmupDir, config.options(syncPolicy(config.sync())))) {
            measure(warmup, config.threads(), Math.max(config.threads(), Math.min(config.num() / 10, 20_000)),
                    fillOperation(config.valueSize()));
        } finally {
            deleteRecursively(warmupDir);
        }
        try (LsmStore store = LsmStore.open(dir, config.options(syncPolicy(config.sync())))) {
            Map<String, Long> before = store.stats().snapshot();
            Measured m = measure(store, config.threads(), config.num(), fillOperation(config.valueSize()));
            Map<String, Long> stats = delta(before, store.stats().snapshot());
            return new Result(config, m.seconds, m.latency, stats, tableBytes(dir), store.spaceUsage());
        }
    }

    /** Untimed fill, reopen, warm-up, then measured reads. */
    private static Result runRead(Config config, Path dir) throws Exception {
        try (LsmStore store = LsmStore.open(dir, config.options(SyncPolicy.NONE))) {
            fillInRandomOrder(store, config.num(), config.valueSize());
        }
        Operation op = readOperation(config);
        try (LsmStore store = LsmStore.open(dir, config.options(SyncPolicy.NONE))) {
            store.awaitBackgroundIdleForTesting();
            measure(store, config.threads(), Math.max(config.threads(), config.reads() / 10), op);
            Map<String, Long> before = store.stats().snapshot();
            Measured m = measure(store, config.threads(), config.reads(), op);
            Map<String, Long> stats = delta(before, store.stats().snapshot());
            return new Result(config, m.seconds, m.latency, stats, tableBytes(dir), store.spaceUsage());
        }
    }

    /** Untimed fill, reopen, settle, warm-up, then measured overwrites of present keys. */
    private static Result runOverwrite(Config config, Path dir) throws Exception {
        try (LsmStore store = LsmStore.open(dir, config.options(SyncPolicy.NONE))) {
            fillInRandomOrder(store, config.num(), config.valueSize());
        }
        long n = config.num();
        int valueSize = config.valueSize();
        Operation op = (store, random, i) -> {
            byte[] value = new byte[valueSize];
            random.nextBytes(value);
            store.put(key(2 * random.nextLong(n)), value);
        };
        try (LsmStore store = LsmStore.open(dir, config.options(syncPolicy(config.sync())))) {
            store.awaitBackgroundIdleForTesting();
            measure(store, config.threads(), Math.max(config.threads(), config.reads() / 10), op);
            Map<String, Long> before = store.stats().snapshot();
            Measured m = measure(store, config.threads(), config.reads(), op);
            Map<String, Long> stats = delta(before, store.stats().snapshot());
            return new Result(config, m.seconds, m.latency, stats, tableBytes(dir), store.spaceUsage());
        }
    }

    private static Operation fillOperation(int valueSize) {
        return (store, random, i) -> {
            byte[] key = new byte[16];
            random.nextBytes(key);
            byte[] value = new byte[valueSize];
            random.nextBytes(value);
            store.put(key, value);
        };
    }

    private static Operation readOperation(Config config) {
        long n = config.num();
        return switch (config.workload()) {
            case "readrandom" -> (store, random, i) -> store.get(key(2 * random.nextLong(n)));
            case "readmissing" -> (store, random, i) -> store.get(key(2 * random.nextLong(n) + 1));
            case "readhot" -> (store, random, i) -> {
                long hot = Math.max(1, n / 100);
                long index = random.nextInt(10) < 9 ? random.nextLong(hot) : random.nextLong(n);
                store.get(key(2 * index));
            };
            case "scan100" -> (store, random, i) -> {
                // Bounded by the 101st key, as in Phase 4, so results stay comparable.
                long start = random.nextLong(Math.max(1, n - 100));
                try (KvIterator it = store.scan(key(2 * start), key(2 * (start + 100)))) {
                    while (it.hasNext()) {
                        it.next();
                    }
                }
            };
            default -> throw new IllegalArgumentException("unknown workload " + config.workload()
                    + " (fillrandom, readrandom, readmissing, readhot, scan100, overwrite)");
        };
    }

    private record Measured(double seconds, Histogram latency) {}

    /** Runs {@code ops} operations over {@code threads} threads, timing each one. */
    private static Measured measure(LsmStore store, int threads, long ops, Operation op) throws Exception {
        Histogram[] histograms = new Histogram[threads];
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                long share = ops / threads + (t < ops % threads ? 1 : 0);
                Histogram histogram = new Histogram(Duration.ofMinutes(1).toNanos(), 3);
                histograms[t] = histogram;
                SplittableRandom random = new SplittableRandom(42 + t);
                futures.add(pool.submit(() -> {
                    start.await();
                    for (long i = 0; i < share; i++) {
                        long t0 = System.nanoTime();
                        op.run(store, random, i);
                        histogram.recordValue(System.nanoTime() - t0);
                    }
                    return null;
                }));
            }
            long began = System.nanoTime();
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
            double seconds = (System.nanoTime() - began) / 1e9;
            Histogram merged = new Histogram(Duration.ofMinutes(1).toNanos(), 3);
            for (Histogram h : histograms) {
                merged.add(h);
            }
            return new Measured(seconds, merged);
        }
    }

    /** Writes {@code num} keys in a random order, so every flushed table spans the whole key range. */
    private static void fillInRandomOrder(LsmStore store, long num, int valueSize) throws IOException {
        long[] order = new long[(int) num];
        for (int i = 0; i < num; i++) {
            order[i] = i;
        }
        SplittableRandom random = new SplittableRandom(7);
        for (int i = order.length - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            long tmp = order[i];
            order[i] = order[j];
            order[j] = tmp;
        }
        byte[] value = new byte[valueSize];
        for (long index : order) {
            random.nextBytes(value);
            store.put(key(2 * index), value);
        }
    }

    /** 16-byte, zero-padded decimal keys, so key order is numeric order. */
    private static byte[] key(long n) {
        return ("k%015d".formatted(n)).getBytes(StandardCharsets.US_ASCII);
    }

    private static SyncPolicy syncPolicy(String name) {
        return switch (name) {
            case "every" -> SyncPolicy.EVERY_WRITE;
            case "periodic" -> SyncPolicy.periodic(Duration.ofSeconds(1));
            case "none" -> SyncPolicy.NONE;
            default -> throw new IllegalArgumentException("--sync must be every, periodic or none, got " + name);
        };
    }

    private static Map<String, Long> delta(Map<String, Long> before, Map<String, Long> after) {
        Map<String, Long> d = new HashMap<>();
        after.forEach((k, v) -> d.put(k, v - before.getOrDefault(k, 0L)));
        return d;
    }

    private static long tableBytes(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            long total = 0;
            for (Path p : files.filter(p -> p.toString().endsWith(".sst")).toList()) {
                total += Files.size(p);
            }
            return total;
        }
    }

    private static String describe(Result r) {
        Config c = r.config();
        String io = c.isRead()
                ? "  %.2f block reads/op, cache hit %.1f%%, %.2f tables probed/op, %.2f bloom negatives/op".formatted(
                        r.perOp("block_reads"), r.cacheHitPercent(), r.perOp("bloom_checks"), r.perOp("bloom_negatives"))
                : ("  (%s writes/fsync)  write amp %.2f (%.2f without the log)  stalls %.2f s: %d slowdowns,"
                        + " %d memtable, %d level-0").formatted(
                        r.stats().getOrDefault("wal_syncs", 0L) == 0 ? "no"
                                : "%.1f".formatted((double) c.ops() / r.stats().get("wal_syncs")),
                        r.writeAmplification(true), r.writeAmplification(false),
                        r.stats().getOrDefault("stall_micros", 0L) / 1e6, r.stats().getOrDefault("slowdown_stalls", 0L),
                        r.stats().getOrDefault("memtable_stalls", 0L), r.stats().getOrDefault("level0_stalls", 0L));
        return ("%-11s %-9s sync=%-5s threads=%-2d num=%d bloom=%d cache=%dMB block=%d restart=%d : %,10.0f ops/s"
                + "  p50 %7.1f us  p99 %7.1f us  p99.9 %8.1f us%s  tables %,d B, space amp %.2f").formatted(
                c.workload(), c.compaction().name().toLowerCase(Locale.ROOT), c.sync(), c.threads(), c.num(), c.bloomBits(), c.cacheMb(), c.blockSize(),
                c.restartInterval(), r.opsPerSecond(), r.micros(50), r.micros(99), r.micros(99.9), io, r.tableBytes(),
                r.space().amplification());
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
        long walSyncs = r.stats().getOrDefault("wal_syncs", 0L);
        csv.append(String.join(",", Instant.now().toString(), "lsm", c.workload(), c.isRead() ? "none" : c.sync(),
                Integer.toString(c.threads()), Long.toString(c.num()), Integer.toString(c.valueSize()),
                Integer.toString(c.bloomBits()), Integer.toString(c.cacheMb()), Integer.toString(c.blockSize()),
                Integer.toString(c.restartInterval()), "%.3f".formatted(r.seconds()), "%.0f".formatted(r.opsPerSecond()),
                "%.1f".formatted(r.micros(50)), "%.1f".formatted(r.micros(99)), "%.1f".formatted(r.micros(99.9)),
                "%.1f".formatted(r.latencyNanos().getMaxValue() / 1_000.0),
                Long.toString(r.stats().getOrDefault("wal_records", 0L)), Long.toString(walSyncs),
                walSyncs == 0 || c.isRead() ? "" : "%.1f".formatted((double) c.ops() / walSyncs),
                c.isRead() ? "%.3f".formatted(r.perOp("block_reads")) : "",
                c.isRead() && !Double.isNaN(r.cacheHitPercent()) ? "%.1f".formatted(r.cacheHitPercent()) : "",
                c.isRead() ? "%.3f".formatted(r.perOp("bloom_negatives")) : "",
                Long.toString(r.tableBytes()),
                c.isRead() ? "" : "%.3f".formatted(r.writeAmplification(true)),
                c.isRead() ? "" : "%.3f".formatted(r.writeAmplification(false)),
                "%.3f".formatted(r.space().amplification()),
                c.compaction().name().toLowerCase(Locale.ROOT),
                c.isRead() ? "%.3f".formatted(r.perOp("bloom_checks")) : ""));
        csv.append('\n');
        Files.writeString(out, csv, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private static List<String> list(Map<String, String> flags, String name, String fallback) {
        return Arrays.stream(flags.getOrDefault(name, fallback).split(",")).map(String::trim).toList();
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
