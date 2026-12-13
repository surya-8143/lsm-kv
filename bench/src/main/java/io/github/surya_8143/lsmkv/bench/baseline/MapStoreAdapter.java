package io.github.surya_8143.lsmkv.bench.baseline;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.WriteOptions;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An in-memory {@link KvStore} over the JDK's {@link ConcurrentSkipListMap}: no disk, no durability,
 * no copying beyond what the interface requires. It is the upper bound in {@code DbBench}: how fast
 * the benchmark harness itself can go with a good concurrent ordered map behind it.
 *
 * <p>Batches are applied one operation at a time, so readers can see part of one; sync options are
 * ignored, since nothing is ever durable.
 */
public final class MapStoreAdapter implements KvStore, BenchCounters {

    private final ConcurrentSkipListMap<byte[], byte[]> map = new ConcurrentSkipListMap<>(Arrays::compareUnsigned);
    private final Stats stats = new Stats();
    private final AtomicLong userBytes = new AtomicLong();
    private volatile boolean closed;

    @Override
    public void put(byte[] key, byte[] value) {
        ensureOpen();
        map.put(key.clone(), value.clone());
        userBytes.addAndGet(key.length + value.length);
    }

    @Override
    public byte[] get(byte[] key) {
        ensureOpen();
        byte[] value = map.get(Objects.requireNonNull(key, "key"));
        return value == null ? null : value.clone();
    }

    @Override
    public void delete(byte[] key) {
        ensureOpen();
        map.remove(key);
        userBytes.addAndGet(key.length);
    }

    @Override
    public void write(WriteBatch batch) {
        write(batch, WriteOptions.DEFAULT);
    }

    @Override
    public void write(WriteBatch batch, WriteOptions options) {
        ensureOpen();
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                MapStoreAdapter.this.put(key, value);
            }

            @Override
            public void delete(byte[] key) {
                MapStoreAdapter.this.delete(key);
            }
        });
    }

    @Override
    public KvIterator scan(byte[] startInclusive, byte[] endExclusive) {
        ensureOpen();
        NavigableMap<byte[], byte[]> range = map;
        if (startInclusive != null) {
            range = range.tailMap(startInclusive, true);
        }
        if (endExclusive != null) {
            range = range.headMap(endExclusive, false);
        }
        Iterator<Map.Entry<byte[], byte[]>> it = range.entrySet().iterator();
        return new KvIterator() {
            private boolean open = true;

            @Override
            public boolean hasNext() {
                return open && it.hasNext();
            }

            @Override
            public KvEntry next() {
                Map.Entry<byte[], byte[]> e = it.next();
                return new KvEntry(e.getKey().clone(), e.getValue().clone());
            }

            @Override
            public void close() {
                open = false;
            }
        };
    }

    @Override
    public void syncWal() {
        ensureOpen();
    }

    @Override
    public Stats stats() {
        return stats;
    }

    @Override
    public Map<String, Long> counters() {
        return Map.of("user_bytes", userBytes.get());
    }

    @Override
    public void close() {
        closed = true;
        map.clear();
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("store is closed");
        }
    }
}
