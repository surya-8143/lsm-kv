package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Write amplification from the store's counters, space amplification from a merge of the tables. */
class AmplificationTest {

    @TempDir
    Path dir;

    /** Compaction runs only when asked for, so each test controls the layout. */
    private final Options options = Options.forTesting().toBuilder()
            .syncPolicy(SyncPolicy.NONE).env(NoSyncEnv.INSTANCE)
            .l0CompactionTrigger(1_000).l0SlowdownTrigger(1_000).l0StopTrigger(1_000).build();

    @Test
    void userBytesCountTheKeysAndValuesOfEveryWrite() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("ab"), utf8("123"));
            store.delete(utf8("ab"));
            store.write(new WriteBatch().put(utf8("c"), utf8("4")).delete(utf8("d")));

            assertThat(store.stats().userBytes()).isEqualTo(5 + 2 + 2 + 1);
            assertThat(store.stats().snapshot()).containsEntry("user_bytes", 10L);
        }
    }

    @Test
    void writeAmplificationAddsUpTheLogFlushesAndCompactions() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            Stats stats = store.stats();
            assertThat(stats.writeAmplification()).as("nothing written yet").isNaN();
            assertThat(stats.writeAmplificationWithoutWal()).isNaN();

            for (int round = 0; round < 3; round++) {
                writeAll(store, 200, "round" + round);
                store.flushForTesting();
            }
            double beforeCompaction = stats.writeAmplificationWithoutWal();
            store.compactAllForTesting();

            double user = stats.userBytes();
            assertThat(stats.walBytes()).isPositive();
            assertThat(stats.flushBytes()).isPositive();
            assertThat(stats.compactionBytesWritten()).isPositive();
            assertThat(stats.writeAmplification())
                    .isCloseTo((stats.walBytes() + stats.flushBytes() + stats.compactionBytesWritten()) / user, within(1e-9));
            assertThat(stats.writeAmplificationWithoutWal())
                    .isCloseTo((stats.flushBytes() + stats.compactionBytesWritten()) / user, within(1e-9));
            assertThat(stats.writeAmplificationWithoutWal()).as("compaction rewrote data").isGreaterThan(beforeCompaction);
            assertThat(stats.writeAmplification()).isGreaterThan(stats.writeAmplificationWithoutWal());
        }
    }

    @Test
    void spaceAmplificationCountsShadowedCopiesUntilCompactionDropsThem() throws IOException {
        int keys = 200;
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int round = 0; round < 3; round++) {
                writeAll(store, keys, "round" + round);
                store.flushForTesting();
            }
            SpaceUsage threeCopies = store.spaceUsage();
            assertThat(threeCopies.liveKeys()).isEqualTo(keys);
            assertThat(threeCopies.liveBytes()).isEqualTo(keys * (key(0).length + value("round0").length));
            assertThat(threeCopies.tableBytes()).isEqualTo(store.versionForTesting().levelBytes(0));

            store.compactAllForTesting();
            SpaceUsage oneCopy = store.spaceUsage();
            assertThat(oneCopy.liveKeys()).isEqualTo(keys);
            assertThat(oneCopy.liveBytes()).isEqualTo(threeCopies.liveBytes());
            assertThat(oneCopy.amplification()).isBetween(0.8, 1.3);
            assertThat(threeCopies.amplification() / oneCopy.amplification()).as("three copies of everything").isBetween(2.7, 3.3);

            for (int i = 0; i < keys; i += 2) {
                store.delete(key(i));
            }
            store.flushForTesting();
            SpaceUsage halfDeleted = store.spaceUsage();
            assertThat(halfDeleted.liveKeys()).isEqualTo(keys / 2);
            assertThat(halfDeleted.amplification()).as("deleted values still on disk").isGreaterThan(1.8);

            store.compactAllForTesting();
            SpaceUsage compacted = store.spaceUsage();
            assertThat(compacted.liveKeys()).isEqualTo(keys / 2);
            assertThat(compacted.amplification()).isBetween(0.8, 1.3);
        }
    }

    @Test
    void anEmptyStoreHasNoTablesAndUnflushedWritesAreNotCounted() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(store.spaceUsage()).isEqualTo(new SpaceUsage(0, 0, 0));
            assertThat(store.spaceUsage().amplification()).isNaN();

            store.put(utf8("k"), utf8("v"));
            assertThat(store.spaceUsage().liveKeys()).as("still in the memtable").isZero();
            store.flushForTesting();
            assertThat(store.spaceUsage().liveKeys()).isEqualTo(1);
        }
    }

    private static void writeAll(LsmStore store, int keys, String tag) throws IOException {
        for (int i = 0; i < keys; i++) {
            store.put(key(i), value(tag));
        }
    }

    private static byte[] key(int i) {
        return utf8("key%03d".formatted(i));
    }

    private static byte[] value(String tag) {
        return utf8((tag + "-").repeat(20));
    }
}
