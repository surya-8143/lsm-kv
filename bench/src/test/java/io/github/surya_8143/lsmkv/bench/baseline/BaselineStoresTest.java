package io.github.surya_8143.lsmkv.bench.baseline;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The RocksDB and in-memory baselines behave like a {@link KvStore}, including unsigned key order. */
class BaselineStoresTest {

    @TempDir
    Path dir;

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    /** The operations every baseline must agree on; returns the scan of [b, e) afterwards. */
    private static List<String> exercise(KvStore store) throws Exception {
        store.put(b("a"), b("1"));
        store.put(b("b"), b("2"));
        store.put(b("c"), b("3"));
        store.put(new byte[] {(byte) 0xC8}, b("high"));
        store.delete(b("a"));
        store.write(new WriteBatch().put(b("d"), b("4")).delete(b("c")).put(b("b"), b("2b")));
        assertThat(store.get(b("a"))).isNull();
        assertThat(store.get(b("b"))).isEqualTo(b("2b"));
        assertThat(store.get(b("missing"))).isNull();
        store.syncWal();
        List<String> seen = new ArrayList<>();
        try (KvIterator it = store.scan(b("b"), null)) {
            while (it.hasNext()) {
                KvEntry e = it.next();
                seen.add(new String(e.key(), StandardCharsets.ISO_8859_1) + "=" + new String(e.value(), StandardCharsets.ISO_8859_1));
            }
        }
        List<String> bounded = new ArrayList<>();
        try (KvIterator it = store.scan(null, b("d"))) {
            it.forEachRemaining(e -> bounded.add(new String(e.key(), StandardCharsets.ISO_8859_1)));
        }
        assertThat(bounded).containsExactly("b");
        return seen;
    }

    @Test
    void theInMemoryMap() throws Exception {
        try (MapStoreAdapter store = new MapStoreAdapter()) {
            assertThat(exercise(store)).containsExactly("b=2b", "d=4", "È=high");
            assertThat(store.counters().get("user_bytes")).isPositive();
        }
    }

    @Test
    void rocksDb() throws Exception {
        try (RocksAdapter store = RocksAdapter.open(dir, SyncPolicy.EVERY_WRITE, 10, 8 << 20, 4096, 16)) {
            assertThat(exercise(store)).containsExactly("b=2b", "d=4", "È=high");
            store.flush();
            store.awaitIdle();
            assertThat(store.counters().get("user_bytes")).isPositive();
            assertThat(store.counters().get("wal_syncs")).isPositive();
        }
        try (RocksAdapter store = RocksAdapter.open(dir, SyncPolicy.NONE, 0, 0, 4096, 16)) {
            assertThat(store.get(b("d"))).as("data survives a reopen").isEqualTo(b("4"));
        }
    }
}
