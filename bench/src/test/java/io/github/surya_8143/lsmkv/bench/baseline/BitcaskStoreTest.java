package io.github.surya_8143.lsmkv.bench.baseline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BitcaskStoreTest {

    @TempDir
    Path dir;

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private Path dataFile() {
        return dir.resolve(BitcaskStore.DATA_FILE);
    }

    @Test
    void putGetOverwriteDelete() throws IOException {
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            assertThat(store.get(b("k"))).isNull();
            store.put(b("k"), b("v1"));
            assertThat(store.get(b("k"))).isEqualTo(b("v1"));
            store.put(b("k"), b("v2"));
            assertThat(store.get(b("k"))).isEqualTo(b("v2"));
            store.put(b("empty"), new byte[0]);
            assertThat(store.get(b("empty"))).isEmpty();
            store.delete(b("k"));
            assertThat(store.get(b("k"))).isNull();
            store.delete(b("never there"));
            assertThat(store.size()).isEqualTo(1);
        }
    }

    @Test
    void theIndexIsRebuiltOnOpen() throws IOException {
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            for (int i = 0; i < 1_000; i++) {
                store.put(b("key" + i), b("value" + i));
            }
            for (int i = 0; i < 1_000; i += 3) {
                store.delete(b("key" + i));
            }
            store.write(new WriteBatch().put(b("key1"), b("rewritten")).delete(b("key2")));
        }
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            for (int i = 0; i < 1_000; i++) {
                String expected = i % 3 == 0 || i == 2 ? null : i == 1 ? "rewritten" : "value" + i;
                assertThat(store.get(b("key" + i))).as("key%d", i).isEqualTo(expected == null ? null : b(expected));
            }
        }
    }

    @Test
    void aTornLastRecordIsCutOffOnOpen() throws IOException {
        long sizeAfterTwo;
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            store.put(b("a"), b("1"));
            store.put(b("b"), b("2"));
            sizeAfterTwo = Files.size(dataFile());
            store.write(new WriteBatch().put(b("c"), b("3")).put(b("d"), b("4")));
        }
        try (RandomAccessFile raf = new RandomAccessFile(dataFile().toFile(), "rw")) {
            raf.setLength(raf.length() - 3);
        }
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            assertThat(store.get(b("a"))).isEqualTo(b("1"));
            assertThat(store.get(b("b"))).isEqualTo(b("2"));
            assertThat(store.get(b("c"))).as("a torn batch is lost whole").isNull();
            assertThat(store.get(b("d"))).isNull();
            assertThat(Files.size(dataFile())).isEqualTo(sizeAfterTwo);
            store.put(b("e"), b("5"));
        }
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            assertThat(store.get(b("e"))).as("writes after the cut are readable").isEqualTo(b("5"));
        }
    }

    @Test
    void aCorruptRecordEndsTheLog() throws IOException {
        long sizeAfterOne;
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            store.put(b("a"), b("1"));
            sizeAfterOne = Files.size(dataFile());
            store.put(b("b"), b("2"));
            store.put(b("c"), b("3"));
        }
        try (RandomAccessFile raf = new RandomAccessFile(dataFile().toFile(), "rw")) {
            raf.seek(sizeAfterOne + 10);
            int original = raf.read();
            raf.seek(sizeAfterOne + 10);
            raf.write(original ^ 0x40);
        }
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            assertThat(store.get(b("a"))).isEqualTo(b("1"));
            assertThat(store.get(b("b"))).isNull();
            assertThat(store.get(b("c"))).as("nothing after a bad record is trusted").isNull();
        }
    }

    @Test
    void overwritesGrowTheFileBecauseNothingIsMerged() throws IOException {
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            store.put(b("k"), new byte[1_000]);
            long one = Files.size(dataFile());
            for (int i = 0; i < 99; i++) {
                store.put(b("k"), new byte[1_000]);
            }
            assertThat(Files.size(dataFile())).isEqualTo(100 * one);
            assertThat(store.size()).isEqualTo(1);
        }
    }

    @Test
    void scansAreUnsupported() throws IOException {
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            assertThatThrownBy(() -> store.scan(null, null)).isInstanceOf(UnsupportedOperationException.class);
        }
    }

    @Test
    void syncPoliciesSyncWhenTheyPromise() throws Exception {
        try (BitcaskStore store = BitcaskStore.open(dir.resolve("every"), SyncPolicy.EVERY_WRITE)) {
            for (int i = 0; i < 10; i++) {
                store.put(b("k" + i), b("v"));
            }
            assertThat(store.counters().get("wal_syncs")).isEqualTo(10);
        }
        try (BitcaskStore store = BitcaskStore.open(dir.resolve("none"), SyncPolicy.NONE)) {
            store.put(b("k"), b("v"));
            assertThat(store.counters().get("wal_syncs")).isZero();
        }
        try (BitcaskStore store = BitcaskStore.open(dir.resolve("periodic"), SyncPolicy.periodic(Duration.ofMillis(10)))) {
            store.put(b("k"), b("v"));
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (store.counters().get("wal_syncs") == 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(store.counters().get("wal_syncs")).isPositive();
        }
    }

    @Test
    void countsUserAndAppendedBytes() throws IOException {
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            store.put(b("key"), b("value"));
            store.delete(b("key"));
            assertThat(store.counters().get("user_bytes")).isEqualTo(3 + 5 + 3);
            assertThat(store.counters().get("flush_bytes")).isEqualTo(Files.size(dataFile()));
        }
    }

    @Test
    void concurrentWritersAndReaders() throws Exception {
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE);
             ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                int writer = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 2_000; i++) {
                        store.put(b("w" + writer + "-" + i), b("v" + i));
                    }
                    return null;
                }));
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 2_000; i++) {
                        byte[] v = store.get(b("w" + writer + "-" + i));
                        if (v != null) {
                            assertThat(v).isEqualTo(b("v" + i));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
            assertThat(store.size()).isEqualTo(8_000);
        }
        try (BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.NONE)) {
            assertThat(store.size()).isEqualTo(8_000);
            assertThat(store.get(b("w3-1999"))).isEqualTo(b("v1999"));
        }
    }

    @Test
    void aClosedStoreRejectsCalls() throws IOException {
        BitcaskStore store = BitcaskStore.open(dir, SyncPolicy.periodic(Duration.ofMillis(5)));
        store.close();
        store.close();
        assertThatThrownBy(() -> store.get(b("k"))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.put(b("k"), b("v"))).isInstanceOf(IllegalStateException.class);
    }
}
