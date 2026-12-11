package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

class LsmStoreTest {

    @TempDir
    Path dir;

    private LsmStore store;

    @BeforeEach
    void open() throws IOException {
        store = LsmStore.open(dir, Options.forTesting().toBuilder().maxKeySize(100).maxValueSize(1000).build());
    }

    @AfterEach
    void close() throws IOException {
        store.close();
    }

    @Test
    void getReturnsWhatWasPut() throws IOException {
        store.put(utf8("k"), utf8("v"));
        assertThat(store.get(utf8("k"))).isEqualTo(utf8("v"));
    }

    @Test
    void getOfAnAbsentKeyIsNull() throws IOException {
        assertThat(store.get(utf8("missing"))).isNull();
    }

    @Test
    void putOverwrites() throws IOException {
        store.put(utf8("k"), utf8("v1"));
        store.put(utf8("k"), utf8("v2"));
        assertThat(store.get(utf8("k"))).isEqualTo(utf8("v2"));
    }

    @Test
    void deleteHidesTheKey() throws IOException {
        store.put(utf8("k"), utf8("v"));
        store.delete(utf8("k"));
        assertThat(store.get(utf8("k"))).isNull();
        store.delete(utf8("never-written"));
        assertThat(store.get(utf8("never-written"))).isNull();
    }

    @Test
    void emptyValuesAreValues() throws IOException {
        store.put(utf8("k"), Bytes.EMPTY);
        assertThat(store.get(utf8("k"))).isEmpty();
    }

    @Test
    void putCopiesItsInputAndGetReturnsACopy() throws IOException {
        byte[] key = utf8("k");
        byte[] value = utf8("v");
        store.put(key, value);
        key[0] = 'x';
        value[0] = 'y';
        byte[] read = store.get(utf8("k"));
        assertThat(read).isEqualTo(utf8("v"));
        read[0] = 'z';
        assertThat(store.get(utf8("k"))).isEqualTo(utf8("v"));
    }

    @Test
    void writeAppliesABatchInOrder() throws IOException {
        store.put(utf8("b"), utf8("old"));
        store.write(new WriteBatch()
                .put(utf8("a"), utf8("1"))
                .delete(utf8("b"))
                .put(utf8("c"), utf8("first"))
                .put(utf8("c"), utf8("second")));
        assertThat(store.get(utf8("a"))).isEqualTo(utf8("1"));
        assertThat(store.get(utf8("b"))).isNull();
        assertThat(store.get(utf8("c"))).isEqualTo(utf8("second"));
    }

    @Test
    void anInvalidBatchAppliesNothing() throws IOException {
        WriteBatch batch = new WriteBatch().put(utf8("a"), utf8("1")).put(Bytes.EMPTY, utf8("2"));
        assertThatThrownBy(() -> store.write(batch)).isInstanceOf(IllegalArgumentException.class);
        assertThat(store.get(utf8("a"))).isNull();
    }

    @Test
    void syncWriteOptionIsAccepted() throws IOException {
        store.write(new WriteBatch().put(utf8("k"), utf8("v")), WriteOptions.SYNC);
        store.syncWal();
        assertThat(store.get(utf8("k"))).isEqualTo(utf8("v"));
    }

    @Test
    void nullArgumentsThrowNullPointerException() {
        assertThatThrownBy(() -> store.put(null, utf8("v"))).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> store.put(utf8("k"), null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> store.get(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> store.delete(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> store.write(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> store.write(new WriteBatch(), null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void emptyKeysAreRejected() {
        assertThatThrownBy(() -> store.put(Bytes.EMPTY, utf8("v"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.get(Bytes.EMPTY)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.delete(Bytes.EMPTY)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void keysAndValuesUpToTheLimitAreAcceptedAndLargerOnesRejected() throws IOException {
        store.put(new byte[100], new byte[1000]);
        assertThat(store.get(new byte[100])).hasSize(1000);
        assertThatThrownBy(() -> store.put(new byte[101], utf8("v")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("101");
        assertThatThrownBy(() -> store.put(utf8("k"), new byte[1001]))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("1001");
        assertThatThrownBy(() -> store.get(new byte[101])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.delete(new byte[101])).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void scanReturnsLiveEntriesInRange() throws IOException {
        for (String k : List.of("a", "b", "c", "d", "e")) {
            store.put(utf8(k), utf8(k.toUpperCase()));
        }
        store.delete(utf8("c"));
        assertThat(scan(null, null)).containsExactly("a=A", "b=B", "d=D", "e=E");
        assertThat(scan("b", "e")).containsExactly("b=B", "d=D");
        assertThat(scan("c", null)).containsExactly("d=D", "e=E");
        assertThat(scan(null, "b")).containsExactly("a=A");
        assertThat(scan("x", null)).isEmpty();
    }

    @Test
    void aClosedScanIteratorIsExhausted() throws IOException {
        store.put(utf8("a"), utf8("1"));
        KvIterator it = store.scan(null, null);
        it.close();
        it.close();
        assertThat(it.hasNext()).isFalse();
    }

    @Test
    void aClosedStoreRejectsOperations() throws IOException {
        store.close();
        store.close();
        List<Executable> calls = List.of(
                () -> store.put(utf8("k"), utf8("v")),
                () -> store.get(utf8("k")),
                () -> store.delete(utf8("k")),
                () -> store.write(new WriteBatch()),
                () -> store.scan(null, null),
                store::syncWal);
        for (Executable call : calls) {
            assertThatThrownBy(call::execute).isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
        }
        assertThat(store.stats()).isNotNull();
    }

    @Test
    void statsCountOperationsAndWhereGetsWereAnswered() throws IOException {
        store.put(utf8("a"), utf8("1"));
        store.write(new WriteBatch().put(utf8("b"), utf8("2")).put(utf8("c"), utf8("3")).delete(utf8("a")));
        store.get(utf8("b"));        // answered by the memtable
        store.get(utf8("a"));        // a tombstone, also answered by the memtable
        store.get(utf8("missing"));  // nobody knows it
        try (KvIterator it = store.scan(null, null)) {
            it.forEachRemaining(e -> { });
        }

        Stats stats = store.stats();
        assertThat(stats.puts()).isEqualTo(3);
        assertThat(stats.deletes()).isEqualTo(1);
        assertThat(stats.writeBatches()).isEqualTo(2);
        assertThat(stats.gets()).isEqualTo(3);
        assertThat(stats.getsFromMemtable()).isEqualTo(2);
        assertThat(stats.getMisses()).isEqualTo(1);
        assertThat(stats.scans()).isEqualTo(1);
        assertThat(stats.snapshot()).containsEntry("puts", 3L).containsEntry("get_misses", 1L);
    }

    @Test
    void concurrentWritersAndReadersSeeConsistentData() throws Exception {
        // A 32 KiB memtable: flushes happen while readers run, without piling up hundreds of tables.
        store.close();
        store = LsmStore.open(dir, Options.forTesting().toBuilder().memtableSize(32 * 1024).build());
        int writers = 4;
        int perWriter = 2_000;
        try (ExecutorService pool = Executors.newFixedThreadPool(writers + 2)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                int id = w;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perWriter; i++) {
                        store.put(utf8("w%d-%05d".formatted(id, i)), utf8(Integer.toString(i)));
                    }
                    return null;
                }));
            }
            for (int r = 0; r < 2; r++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 500; i++) {
                        byte[] v = store.get(utf8("w0-%05d".formatted(i)));
                        assertThat(v == null || Bytes.string(v).equals(Integer.toString(i))).isTrue();
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }
        for (int w = 0; w < writers; w++) {
            for (int i = 0; i < perWriter; i++) {
                assertThat(store.get(utf8("w%d-%05d".formatted(w, i)))).isEqualTo(utf8(Integer.toString(i)));
            }
        }
    }

    private List<String> scan(String start, String end) throws IOException {
        List<String> out = new ArrayList<>();
        try (KvIterator it = store.scan(start == null ? null : utf8(start), end == null ? null : utf8(end))) {
            it.forEachRemaining(e -> out.add(Bytes.string(e.key()) + "=" + Bytes.string(e.value())));
        }
        return out;
    }
}
