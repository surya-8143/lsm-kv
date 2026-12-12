package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.testkit.CrashHarness;
import io.github.surya_8143.lsmkv.testkit.CrashWriterMain;
import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import io.github.surya_8143.lsmkv.version.Manifest;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.Collectors;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Power losses while compactions rewrite the tables, under both compaction styles. Only what was
 * fsynced survives ({@link FaultInjectionEnv}), and with {@link SyncPolicy#EVERY_WRITE} every
 * acknowledged write must: a compaction rewrites data that is already durable, so losing power
 * during one may cost its own work but never a key.
 */
class PowerLossCompactionTest {

    @TempDir
    Path dir;

    private final FaultInjectionEnv env = new FaultInjectionEnv(true);

    /**
     * The new MANIFEST is in place but the directory sync after it never happens. Every table it
     * lists, including the compaction's brand-new outputs, must survive: their directory entries have
     * to be durable before the MANIFEST can name them.
     */
    @ParameterizedTest
    @EnumSource(CompactionStyle.class)
    void powerLossRightAfterACompactionCommitsKeepsEveryTableItLists(CompactionStyle style) throws Exception {
        LsmStore store = LsmStore.open(dir, options(style));
        writeRange(store, 0, 120);
        store.flushForTesting();
        store.awaitBackgroundIdleForTesting();

        Set<Long> before = tablesListed();
        env.cutPowerAfterRenameTo("MANIFEST");
        assertThatThrownBy(store::compactAllForTesting).isInstanceOf(IOException.class);
        assertThat(env.poweredOff()).as("the cut happened during the compaction").isTrue();
        abandon(store);
        assertThat(tablesListed()).as("the surviving MANIFEST lists the compaction's new outputs")
                .anyMatch(n -> !before.contains(n));

        assertThat(recoveredPrefix(style)).isEqualTo(120);
        CrashHarness.checkFiles(dir);
    }

    /**
     * Writers keep a 4 KiB memtable flushing every few writes, so compactions run constantly in the
     * background; the power goes at an arbitrary moment, cutting files at random points in their
     * unsynced tails, then the store reopens and writes on. Ten cycles per seed.
     */
    @ParameterizedTest
    @EnumSource(CompactionStyle.class)
    void everyAcknowledgedWriteSurvivesPowerLossesDuringBackgroundCompactions(CompactionStyle style)
            throws Exception {
        SplittableRandom random = new SplittableRandom(style.ordinal() + 41);
        long written = 0;
        long compactions = 0;
        for (int cycle = 0; cycle < 10; cycle++) {
            LsmStore store = LsmStore.open(dir, options(style));
            assertThat(prefixOf(store)).as("cycle %d", cycle).isEqualTo(written);
            long batch = 60 + random.nextInt(120);
            writeRange(store, written, written + batch);
            written += batch;
            compactions += store.stats().compactions();
            env.simulatePowerLoss(random);
            abandon(store);
        }
        assertThat(compactions).as("compactions ran before the power losses").isGreaterThan(10);
        assertThat(recoveredPrefix(style)).isEqualTo(written);
        CrashHarness.checkFiles(dir);
    }

    private Options options(CompactionStyle style) {
        return Options.forTesting().toBuilder().syncPolicy(SyncPolicy.EVERY_WRITE).compactionStyle(style).env(env)
                .build();
    }

    private static void writeRange(LsmStore store, long from, long to) throws IOException {
        for (long i = from; i < to; i++) {
            store.put(CrashWriterMain.key(i), CrashWriterMain.value(i));
        }
    }

    /** Closes a store whose power was cut; its handles are dead, so closing may fail. */
    private static void abandon(LsmStore store) {
        try {
            store.close();
        } catch (IOException expected) {
            // Nothing it does now reaches the disk.
        }
    }

    private long recoveredPrefix(CompactionStyle style) throws IOException {
        try (LsmStore store = LsmStore.open(dir, options(style))) {
            return prefixOf(store);
        }
    }

    private Set<Long> tablesListed() throws IOException {
        return Manifest.read(NioEnv.INSTANCE, dir).orElseThrow().files().stream()
                .map(f -> f.file().number()).collect(Collectors.toSet());
    }

    /** Returns n where exactly keys 0..n-1 are present with correct values; fails on gaps or extras. */
    private static long prefixOf(LsmStore store) throws IOException {
        long n = 0;
        try (KvIterator it = store.scan(null, null)) {
            while (it.hasNext()) {
                KvEntry e = it.next();
                assertThat(CrashWriterMain.indexOf(e.key())).as("keys must form a prefix").isEqualTo(n);
                assertThat(e.value()).isEqualTo(CrashWriterMain.value(n));
                n++;
            }
        }
        return n;
    }
}
