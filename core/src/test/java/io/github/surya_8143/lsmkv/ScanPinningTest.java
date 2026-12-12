package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Scan iterators pin the super version they started from. */
class ScanPinningTest {

    @TempDir
    Path dir;

    private final Options options = Options.forTesting();

    /**
     * The tables and frozen memtables a scan starts from stay as they were. (The active memtable is
     * read live, see the next test, so this one freezes it before changing anything.)
     */
    @Test
    void aScanSeesTheStoreAsOfTheCallEvenAcrossFlushes() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 10; i++) {
                store.put(key(i), utf8("table"));
            }
            store.flushForTesting();
            for (int i = 10; i < 20; i++) {
                store.put(key(i), utf8("memtable"));
            }

            try (KvIterator scan = store.scan(null, null)) {
                store.flushForTesting();
                store.delete(key(0));
                store.put(key(5), utf8("changed"));
                for (int i = 20; i < 30; i++) {
                    store.put(key(i), utf8("later"));
                }
                store.flushForTesting();
                store.put(key(30), utf8("later"));
                store.flushForTesting();

                List<String> seen = new ArrayList<>();
                scan.forEachRemaining(e -> seen.add(Bytes.string(e.key()) + "=" + Bytes.string(e.value())));
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    expected.add(Bytes.string(key(i)) + "=" + (i < 10 ? "table" : "memtable"));
                }
                assertThat(seen).containsExactlyElementsOf(expected);
            }
            assertThat(store.get(key(0))).isNull();
            assertThat(store.get(key(5))).isEqualTo(utf8("changed"));
        }
    }

    /**
     * Scans are weakly consistent: the active memtable is read live, without a lock or a copy. Writes
     * that finished before the scan started are all there, keys come in order and at most once, and a
     * key written meanwhile shows either its old or its new value (or, if new, may be missing).
     */
    @Test
    void writesMadeDuringAScanMayOrMayNotBeSeen() throws IOException {
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int i = 0; i < 20; i += 2) {
                store.put(key(i), utf8("before"));
            }
            List<String> seen = new ArrayList<>();
            try (KvIterator scan = store.scan(null, null)) {
                KvEntry first = scan.next();
                seen.add(Bytes.string(first.key()) + "=" + Bytes.string(first.value()));
                for (int i = 1; i < 20; i += 2) {
                    store.put(key(i), utf8("during"));
                }
                store.delete(key(10));
                store.put(key(12), utf8("changed"));
                scan.forEachRemaining(e -> seen.add(Bytes.string(e.key()) + "=" + Bytes.string(e.value())));
            }

            assertThat(seen).isSorted().doesNotHaveDuplicates();
            List<String> keys = seen.stream().map(s -> s.substring(0, s.indexOf('='))).toList();
            assertThat(keys).doesNotHaveDuplicates();
            for (int i = 0; i < 20; i++) {
                String k = Bytes.string(key(i));
                List<String> forKey = seen.stream().filter(s -> s.startsWith(k + "=")).toList();
                if (i == 10) {
                    assertThat(forKey).isSubsetOf(List.of(k + "=before"));
                } else if (i == 12) {
                    assertThat(forKey).hasSize(1).isSubsetOf(List.of(k + "=before", k + "=changed"));
                } else if (i % 2 == 0) {
                    assertThat(forKey).containsExactly(k + "=before");
                } else {
                    assertThat(forKey).isSubsetOf(List.of(k + "=during"));
                }
            }
        }
    }

    @Test
    void anOpenScanKeepsItsTablesOpenUntilItIsClosed() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        store.put(utf8("a"), utf8("1"));
        store.flushForTesting();
        store.put(utf8("b"), utf8("2"));
        store.flushForTesting();
        KvIterator scan = store.scan(null, null);
        store.close();

        assertThat(store.openTablesForTesting()).as("pinned by the open scan").isEqualTo(2);
        assertThat(scan.next().key()).isEqualTo(utf8("a"));
        assertThat(scan.next().key()).isEqualTo(utf8("b"));
        assertThat(scan.hasNext()).isFalse();
        scan.close();
        scan.close();
        assertThat(store.openTablesForTesting()).isZero();
        assertThat(store.stats().leakedIterators()).isZero();
    }

    @Test
    void anUnclosedScanIsReportedAndReleasedOnceItIsGarbageCollected() throws Exception {
        LsmStore store = LsmStore.open(dir, options);
        store.put(utf8("a"), utf8("1"));
        store.flushForTesting();
        openAndAbandonAScan(store);
        store.close();
        assertThat(store.openTablesForTesting()).as("pinned until collected").isEqualTo(1);

        long deadline = System.nanoTime() + 30_000_000_000L;
        while (store.openTablesForTesting() > 0 && System.nanoTime() < deadline) {
            System.gc();
            Thread.sleep(10);
        }
        assertThat(store.openTablesForTesting()).isZero();
        assertThat(store.stats().leakedIterators()).isEqualTo(1);
    }

    private static void openAndAbandonAScan(LsmStore store) throws IOException {
        KvIterator scan = store.scan(null, null);
        assertThat(scan.hasNext()).isTrue();
    }

    private static byte[] key(int i) {
        return utf8("key%03d".formatted(i));
    }
}
