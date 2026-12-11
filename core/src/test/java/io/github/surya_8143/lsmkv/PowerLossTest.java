package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.CrashWriterMain;
import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * What each sync policy keeps through a simulated power loss, where everything not fsynced (and
 * every file whose creation wasn't made durable) is lost.
 */
class PowerLossTest {

    @TempDir
    Path dir;

    private final FaultInjectionEnv env = new FaultInjectionEnv(true);

    @Test
    void everyWriteLosesNoAcknowledgedWrite() throws IOException {
        LsmStore store = open(SyncPolicy.EVERY_WRITE);
        writeRange(store, 0, 500);
        crash(store, new SplittableRandom(1));

        assertThat(recoveredPrefix()).isEqualTo(500);
    }

    @Test
    void periodicKeepsEverythingBeforeTheLastSyncAndAPrefixAfterIt() throws IOException {
        for (long seed = 0; seed < 20; seed++) {
            Path db = dir.resolve("seed" + seed);
            // An hour-long interval never fires; the test triggers the sync itself.
            LsmStore store = LsmStore.open(db, options(SyncPolicy.periodic(Duration.ofHours(1))));
            writeRange(store, 0, 200);
            store.syncWal();
            writeRange(store, 200, 400);
            crash(store, new SplittableRandom(seed));

            long recovered = recoveredPrefix(db);
            assertThat(recovered).as("seed %d", seed).isBetween(200L, 400L);
        }
    }

    @Test
    void noSyncKeepsAPrefixOfTheWrites() throws IOException {
        long sawSomeButNotAll = 0;
        for (long seed = 0; seed < 20; seed++) {
            Path db = dir.resolve("seed" + seed);
            LsmStore store = LsmStore.open(db, options(SyncPolicy.NONE));
            writeRange(store, 0, 300);
            crash(store, new SplittableRandom(seed));

            long recovered = recoveredPrefix(db);
            assertThat(recovered).as("seed %d", seed).isBetween(0L, 300L);
            if (recovered > 0 && recovered < 300) {
                sawSomeButNotAll++;
            }
        }
        assertThat(sawSomeButNotAll).as("random cuts should land mid-log in most runs").isPositive();
    }

    @Test
    void cleanCloseMakesEvenUnsyncedPoliciesDurable() throws IOException {
        LsmStore store = open(SyncPolicy.NONE);
        writeRange(store, 0, 100);
        store.close();
        env.simulatePowerLoss();
        assertThat(recoveredPrefix()).isEqualTo(100);
    }

    @Test
    void repeatedPowerLossesKeepEverySyncedWrite() throws IOException {
        SplittableRandom random = new SplittableRandom(7);
        long written = 0;
        for (int cycle = 0; cycle < 10; cycle++) {
            LsmStore store = open(SyncPolicy.EVERY_WRITE);
            assertThat(prefixOf(store)).as("cycle %d", cycle).isEqualTo(written);
            writeRange(store, written, written + 50);
            written += 50;
            crash(store, random);
        }
        assertThat(recoveredPrefix()).isEqualTo(written);
    }

    private LsmStore open(SyncPolicy policy) throws IOException {
        return LsmStore.open(dir, options(policy));
    }

    /** A 64 KiB memtable: each scenario still flushes several times, so power loss also hits tables and the MANIFEST. */
    private Options options(SyncPolicy policy) {
        return Options.forTesting().toBuilder().memtableSize(64 * 1024).syncPolicy(policy).env(env).build();
    }

    private static void writeRange(LsmStore store, long from, long to) throws IOException {
        for (long i = from; i < to; i++) {
            store.put(CrashWriterMain.key(i), CrashWriterMain.value(i));
        }
    }

    /** Pulls the plug, then lets the abandoned store object fail quietly on its dead handles. */
    private void crash(LsmStore store, SplittableRandom random) throws IOException {
        env.simulatePowerLoss(random);
        try {
            store.close();
        } catch (IOException expected) {
            // Its log handle died with the power; nothing it does now reaches the disk.
        }
    }

    private long recoveredPrefix() throws IOException {
        return recoveredPrefix(dir);
    }

    private long recoveredPrefix(Path db) throws IOException {
        try (LsmStore store = LsmStore.open(db, options(SyncPolicy.EVERY_WRITE))) {
            return prefixOf(store);
        }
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
