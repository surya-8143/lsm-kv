package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.BackgroundFlushTest.waitFor;
import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.InvariantChecker;
import io.github.surya_8143.lsmkv.testkit.NoSyncEnv;
import io.github.surya_8143.lsmkv.testkit.TableGateEnv;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Leveled compaction, end to end. */
class CompactionTest {

    private static final int LAST = 6;

    @TempDir
    Path dir;

    private final InvariantChecker checker = new InvariantChecker(NoSyncEnv.INSTANCE);
    private final Options options = Options.forTesting().toBuilder()
            .syncPolicy(SyncPolicy.NONE).env(checker).build();

    /** Every MANIFEST any test here committed passed the {@link InvariantChecker}. */
    @AfterEach
    void everyCommittedLayoutWasValid() {
        checker.assertClean();
    }

    @Test
    void theNewestValueWinsAcrossLevels() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            store.put(utf8("k"), utf8("v1"));
            store.put(utf8("other"), utf8("x"));
            store.compactAllForTesting();
            assertThat(onlyLevelWithFiles(store)).as("compact-all leaves everything in the last level").isEqualTo(LAST);

            store.put(utf8("k"), utf8("v2"));
            store.flushForTesting();
            assertThat(store.get(utf8("k"))).as("level 0 beats level 6").isEqualTo(utf8("v2"));
            assertThat(store.stats().getsFromLevel(0)).isEqualTo(1);
            store.put(utf8("k"), utf8("v3"));
            assertThat(store.get(utf8("k"))).isEqualTo(utf8("v3"));

            store.compactAllForTesting();
            assertThat(store.get(utf8("k"))).as("the merge keeps only the newest").isEqualTo(utf8("v3"));
            assertThat(store.get(utf8("other"))).isEqualTo(utf8("x"));
            assertThat(store.versionForTesting().files(LAST)).singleElement()
                    .extracting(FileMeta::entries).isEqualTo(2L);
        }
        try (LsmStore store = LsmStore.open(dir, options)) {
            assertThat(store.get(utf8("k"))).as("after reopen").isEqualTo(utf8("v3"));
            assertThat(onlyLevelWithFiles(store)).isEqualTo(LAST);
        }
    }

    @Test
    void aTombstoneShadowsDeeperValuesUntilABaseLevelCompactionDropsBoth() throws IOException {
        Options eager = options.toBuilder().l0CompactionTrigger(1).build();
        try (LsmStore store = LsmStore.open(dir, eager)) {
            store.put(utf8("k"), utf8("old"));
            store.put(utf8("other"), utf8("x"));
            store.compactAllForTesting();

            long movesBefore = store.stats().trivialMoves();
            store.put(utf8("a"), utf8("1"));
            store.put(utf8("z"), utf8("2"));
            store.flushForTesting();
            store.awaitBackgroundIdleForTesting();
            assertThat(store.stats().trivialMoves() - movesBefore).as("a..z moved down to L1 untouched").isEqualTo(1);

            store.delete(utf8("k"));
            store.flushForTesting();
            store.awaitBackgroundIdleForTesting();
            // L0 [k] overlapped L1 [a..z], so they were merged into L1. L6 still holds k = old, so
            // the tombstone had to be kept.
            Version v = store.versionForTesting();
            assertThat(v.files(0)).isEmpty();
            assertThat(v.files(1)).singleElement().extracting(FileMeta::entries).as("a, k (tombstone), z").isEqualTo(3L);
            assertThat(store.get(utf8("k"))).as("the tombstone shadows level 6").isNull();
            assertThat(scanKeys(store)).containsExactly("a", "other", "z");

            store.compactAllForTesting();
            // Merged at the base level: the tombstone and the value it shadowed are both gone.
            assertThat(store.versionForTesting().files(LAST)).singleElement()
                    .extracting(FileMeta::entries).isEqualTo(3L);
            assertThat(store.get(utf8("k"))).isNull();
            assertThat(scanKeys(store)).containsExactly("a", "other", "z");
        }
    }

    @Test
    void disjointFlushesAreMovedDownWithoutRewriting() throws IOException {
        // A 64 KiB memtable never fills within a batch, so each flush leaves exactly one L0 table,
        // and keys only ever increase, so no table overlaps anything below it.
        Options eager = options.toBuilder().memtableSize(64 * 1024).l0CompactionTrigger(1).build();
        try (LsmStore store = LsmStore.open(dir, eager)) {
            for (int batch = 0; batch < 12; batch++) {
                for (int i = 0; i < 40; i++) {
                    store.put(utf8("b%02d-%03d".formatted(batch, i)), new byte[256]);
                }
                store.flushForTesting();
                store.awaitBackgroundIdleForTesting();
            }
            Stats stats = store.stats();
            assertThat(stats.trivialMoves()).isPositive().isEqualTo(stats.compactions());
            assertThat(stats.compactionBytesWritten()).as("trivial moves rewrite nothing").isZero();
            assertThat(stats.compactions(1)).as("level 1 outgrew its 32 KiB and moved on too").isPositive();
            assertThat(scanKeys(store)).hasSize(12 * 40).isSorted();
            store.versionForTesting().checkInvariants();
        }
    }

    @Test
    void theCompactPointerSweepsLevelOneRoundRobin() throws IOException {
        Options small = options.toBuilder().level1MaxBytes(8 * 1024).targetFileSize(2 * 1024).build();
        try (LsmStore store = LsmStore.open(dir, small)) {
            Set<String> pointers = new HashSet<>();
            for (int round = 0; round < 30; round++) {
                for (int i = 0; i < 100; i++) {
                    int k = (i * 37 + round * 11) % 400;
                    store.put(utf8("key%03d".formatted(k)), utf8("value-%d-%d".formatted(round, k)));
                }
                store.awaitBackgroundIdleForTesting();
                byte[] pointer = store.compactPointerForTesting(1);
                if (pointer != null) {
                    pointers.add(Bytes.string(pointer));
                }
            }
            assertThat(store.stats().compactions(1)).isGreaterThan(2);
            assertThat(pointers).as("successive level-1 compactions start at different keys").hasSizeGreaterThan(1);
            store.versionForTesting().checkInvariants();
            for (int k = 0; k < 400; k++) {
                assertThat(store.get(utf8("key%03d".formatted(k)))).as("key %d", k).isNotNull();
            }
        }
    }

    @Test
    void replacedTablesAreDeletedAndLiveOnesKept() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 2_000; i++) {
                store.put(utf8("key%05d".formatted(i % 700)), utf8("v" + i));
            }
            store.awaitBackgroundIdleForTesting();
            assertThat(store.stats().compactions()).isPositive();
            assertThat(tableFilesOnDisk()).isEqualTo(liveTables(store));
            store.compactAllForTesting();
            assertThat(tableFilesOnDisk()).isEqualTo(liveTables(store));
            assertThat(store.openTablesForTesting()).isEqualTo(liveTables(store).size());
        }
    }

    @Test
    void writesStallWhenLevelZeroReachesTheStopTrigger() throws Exception {
        TableGateEnv gate = new TableGateEnv();
        Options stalling = Options.forTesting().toBuilder().env(gate).syncPolicy(SyncPolicy.NONE)
                .l0CompactionTrigger(2).l0SlowdownTrigger(2).l0StopTrigger(2).build();
        try (LsmStore store = LsmStore.open(dir, stalling)) {
            gate.closeGateAfter(2);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread writer = Thread.ofPlatform().start(() -> {
                try {
                    for (int i = 0; i < 300; i++) {
                        store.put(utf8("key%04d".formatted(i)), new byte[100]);
                    }
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            // Two flushes got through; the compaction they triggered is held at the gate.
            waitFor(() -> gate.waitingAtGate() == 1);
            // Writes into the next memtable are delayed 1 ms each, then the writer stops.
            waitFor(() -> store.stats().slowdownStalls() > 0 && writer.getState() == Thread.State.WAITING);
            assertThat(writer.isAlive()).isTrue();
            assertThat(store.versionForTesting().files(0)).hasSize(2);

            gate.openGate();
            writer.join(30_000);
            assertThat(failure.get()).isNull();
            assertThat(store.stats().level0Stalls()).isPositive();
            store.awaitBackgroundIdleForTesting();
            assertThat(store.versionForTesting().files(0).size()).isLessThan(2);
            for (int i = 0; i < 300; i++) {
                assertThat(store.get(utf8("key%04d".formatted(i)))).as("key %d", i).hasSize(100);
            }
        } finally {
            gate.openGate();
        }
    }

    private static int onlyLevelWithFiles(LsmStore store) {
        Version v = store.versionForTesting();
        int found = -1;
        for (int level = 0; level < v.numLevels(); level++) {
            if (!v.files(level).isEmpty()) {
                assertThat(found).as("more than one level has files: %s", v).isEqualTo(-1);
                found = level;
            }
        }
        return found;
    }

    private static List<String> scanKeys(LsmStore store) throws IOException {
        List<String> keys = new ArrayList<>();
        try (KvIterator it = store.scan(null, null)) {
            it.forEachRemaining(e -> keys.add(Bytes.string(e.key())));
        }
        return keys;
    }

    private Set<Long> tableFilesOnDisk() throws IOException {
        Set<Long> numbers = new HashSet<>();
        try (Stream<Path> files = Files.list(dir)) {
            files.map(p -> p.getFileName().toString()).filter(n -> n.endsWith(".sst"))
                    .forEach(n -> numbers.add(Long.parseLong(n.substring(0, n.length() - 4))));
        }
        return numbers;
    }

    private static Set<Long> liveTables(LsmStore store) {
        Set<Long> numbers = new HashSet<>();
        store.versionForTesting().allFiles().forEach(f -> numbers.add(f.file().number()));
        return numbers;
    }
}
