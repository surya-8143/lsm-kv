package io.github.surya_8143.lsmkv.bench;

import io.github.surya_8143.lsmkv.CompactionStyle;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.SpaceUsage;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.Stream;

/**
 * Read, write and space amplification of leveled and universal compaction on the same workload.
 * Counts bytes and table probes, not time, so the results don't depend on the machine's speed.
 *
 * <pre>
 *   java -cp bench/target/bench.jar io.github.surya_8143.lsmkv.bench.CompactionComparison \
 *        --num 200000 --overwrites 1000000 --samples 20 --value-size 100 --dir bench-data
 * </pre>
 *
 * For each style: fill {@code --num} keys in random order, then overwrite random keys
 * {@code --overwrites} times in {@code --samples} chunks. After each chunk, without waiting for
 * background work, measure space amplification with a full merge of the tables; universal
 * compaction's swings between merges show up as the gap between the mean and the maximum. At the
 * end: write amplification over the overwrites (without the log, which is the same for both), and
 * {@code --gets} lookups of present keys, with the block cache off, for read amplification as tables
 * probed and blocks read per lookup.
 */
public final class CompactionComparison {

    private CompactionComparison() {}

    /** Entry point; see the class comment for flags. */
    public static void main(String[] args) throws Exception {
        Map<String, String> flags = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            flags.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        int num = Integer.parseInt(flags.getOrDefault("num", "200000"));
        long overwrites = Long.parseLong(flags.getOrDefault("overwrites", "1000000"));
        int samples = Integer.parseInt(flags.getOrDefault("samples", "20"));
        int gets = Integer.parseInt(flags.getOrDefault("gets", "100000"));
        int valueSize = Integer.parseInt(flags.getOrDefault("value-size", "100"));
        Path base = Path.of(flags.getOrDefault("dir", "bench-data"));

        System.out.printf(Locale.ROOT, "%,d keys, %,d overwrites, %d-byte values%n", num, overwrites, valueSize);
        System.out.println("style      write amp  space amp mean / max / settled  tables probed/get  blocks read/get  shape");
        for (CompactionStyle style : CompactionStyle.values()) {
            Path dir = base.resolve("compare-" + style.name().toLowerCase(Locale.ROOT) + "-" + System.nanoTime());
            try {
                run(style, dir, num, overwrites, samples, gets, valueSize);
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    private static void run(CompactionStyle style, Path dir, int num, long overwrites, int samples, int gets,
                            int valueSize) throws IOException {
        Options options = Options.defaults().toBuilder().syncPolicy(SyncPolicy.NONE).compactionStyle(style)
                .blockCacheBytes(0).build();
        SplittableRandom random = new SplittableRandom(11);
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < num; i++) {
                store.put(key(i), value(random, valueSize));
            }
            store.awaitBackgroundIdleForTesting();
            Stats stats = store.stats();
            long userBefore = stats.userBytes();
            long writtenBefore = stats.flushBytes() + stats.compactionBytesWritten();

            double sum = 0;
            double max = 0;
            long chunk = overwrites / samples;
            for (int s = 0; s < samples; s++) {
                for (long i = 0; i < chunk; i++) {
                    store.put(key(random.nextInt(num)), value(random, valueSize));
                }
                double amp = store.spaceUsage().amplification();
                sum += amp;
                max = Math.max(max, amp);
            }
            double writeAmp = (double) (stats.flushBytes() + stats.compactionBytesWritten() - writtenBefore)
                    / (stats.userBytes() - userBefore);

            store.flushForTesting();
            store.awaitBackgroundIdleForTesting();
            SpaceUsage settled = store.spaceUsage();
            long probesBefore = stats.bloomChecks();
            long blocksBefore = stats.blockReads();
            for (int i = 0; i < gets; i++) {
                store.get(key(random.nextInt(num)));
            }
            System.out.printf(Locale.ROOT, "%-10s %9.2f  %9.2f / %.2f / %.2f  %17.2f  %15.2f  %s%n", style.name().toLowerCase(Locale.ROOT),
                    writeAmp, sum / samples, max, settled.amplification(),
                    (double) (stats.bloomChecks() - probesBefore) / gets,
                    (double) (stats.blockReads() - blocksBefore) / gets, shape(store.versionForTesting()));
        }
    }

    private static String shape(Version v) {
        StringBuilder sb = new StringBuilder();
        for (int level = 0; level < v.numLevels(); level++) {
            if (!v.files(level).isEmpty()) {
                sb.append(String.format(Locale.ROOT, "L%d %d files %.1f MB  ", level, v.files(level).size(), v.levelBytes(level) / 1e6));
            }
        }
        return sb.toString().trim();
    }

    private static byte[] key(int i) {
        return "k%015d".formatted(i).getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] value(SplittableRandom random, int size) {
        byte[] value = new byte[size];
        random.nextBytes(value);
        return value;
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
