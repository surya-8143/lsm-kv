package io.github.surya_8143.lsmkv.bench.baseline;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.WriteOptions;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.CompactionStyle;
import org.rocksdb.CompressionType;
import org.rocksdb.FlushOptions;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Statistics;
import org.rocksdb.TickerType;

/**
 * {@link KvStore} over RocksDB (rocksdbjni), configured to match LSM-KV's defaults where the two have
 * the same knob: a 4 MiB write buffer (memtable), 10-bit Bloom filters, a 64 MiB LRU block cache by
 * default, 4 KiB blocks with 16-key restarts, leveled compaction, and no compression (LSM-KV doesn't
 * compress; the benchmark's random values wouldn't compress anyway). Everything else is RocksDB's
 * default, including two background jobs where LSM-KV has one thread, and its own level sizing.
 *
 * <p>Sync policies map to RocksDB's own: {@code EveryWrite} is {@code WriteOptions.setSync(true)} (RocksDB
 * group-commits concurrent writers too), {@code Periodic} a thread calling {@code syncWal()} at that
 * interval, {@code None} neither. Counters come from RocksDB's {@link Statistics} tickers.
 */
public final class RocksAdapter implements KvStore, BenchCounters {

    static {
        RocksDB.loadLibrary();
    }

    private final Options options;
    private final Statistics statistics;
    private final LRUCache cache;
    private final BloomFilter bloom;
    private final RocksDB db;
    private final org.rocksdb.WriteOptions writeOptions;
    private final org.rocksdb.WriteOptions syncedWrite;
    private final Stats stats = new Stats();
    private final CountDownLatch stopSyncer = new CountDownLatch(1);
    private final Thread syncer;
    private volatile boolean closed;

    private RocksAdapter(Path dir, SyncPolicy policy, int bloomBits, long cacheBytes, int blockSize,
                         int restartInterval) throws IOException {
        Files.createDirectories(dir);
        statistics = new Statistics();
        cache = cacheBytes > 0 ? new LRUCache(cacheBytes) : null;
        bloom = bloomBits > 0 ? new BloomFilter(bloomBits, false) : null;
        BlockBasedTableConfig table = new BlockBasedTableConfig().setBlockSize(blockSize)
                .setBlockRestartInterval(restartInterval);
        if (bloom != null) {
            table.setFilterPolicy(bloom);
        }
        if (cache != null) {
            table.setBlockCache(cache);
        } else {
            table.setNoBlockCache(true);
        }
        options = new Options().setCreateIfMissing(true).setWriteBufferSize(4L << 20)
                .setCompressionType(CompressionType.NO_COMPRESSION).setCompactionStyle(CompactionStyle.LEVEL)
                .setStatistics(statistics).setTableFormatConfig(table);
        try {
            db = RocksDB.open(options, dir.toString());
        } catch (RocksDBException e) {
            closeNative();
            throw new IOException(e);
        }
        writeOptions = new org.rocksdb.WriteOptions().setSync(policy instanceof SyncPolicy.EveryWrite);
        syncedWrite = new org.rocksdb.WriteOptions().setSync(true);
        syncer = policy instanceof SyncPolicy.Periodic(var interval) ? startSyncer(interval.toMillis()) : null;
    }

    /** Opens (or creates) a RocksDB database in {@code dir} with the settings described above. */
    public static RocksAdapter open(Path dir, SyncPolicy policy, int bloomBits, long cacheBytes, int blockSize,
                                    int restartInterval) throws IOException {
        return new RocksAdapter(dir, Objects.requireNonNull(policy, "policy"), bloomBits, cacheBytes, blockSize,
                restartInterval);
    }

    @Override
    public void put(byte[] key, byte[] value) throws IOException {
        ensureOpen();
        try {
            db.put(writeOptions, key, value);
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    @Override
    public byte[] get(byte[] key) throws IOException {
        ensureOpen();
        try {
            return db.get(key);
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    @Override
    public void delete(byte[] key) throws IOException {
        ensureOpen();
        try {
            db.delete(writeOptions, key);
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    @Override
    public void write(WriteBatch batch) throws IOException {
        write(batch, WriteOptions.DEFAULT);
    }

    @Override
    public void write(WriteBatch batch, WriteOptions options) throws IOException {
        ensureOpen();
        try (org.rocksdb.WriteBatch rocks = new org.rocksdb.WriteBatch()) {
            RocksDBException[] failure = {null};
            batch.forEach(new WriteBatch.Handler() {
                @Override
                public void put(byte[] key, byte[] value) {
                    try {
                        rocks.put(key, value);
                    } catch (RocksDBException e) {
                        failure[0] = e;
                    }
                }

                @Override
                public void delete(byte[] key) {
                    try {
                        rocks.delete(key);
                    } catch (RocksDBException e) {
                        failure[0] = e;
                    }
                }
            });
            if (failure[0] != null) {
                throw failure[0];
            }
            db.write(options.sync() ? syncedWrite : writeOptions, rocks);
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    @Override
    public KvIterator scan(byte[] startInclusive, byte[] endExclusive) {
        ensureOpen();
        RocksIterator it = db.newIterator();
        if (startInclusive == null) {
            it.seekToFirst();
        } else {
            it.seek(startInclusive);
        }
        return new KvIterator() {
            private boolean open = true;

            @Override
            public boolean hasNext() {
                return open && it.isValid() && (endExclusive == null || Arrays.compareUnsigned(it.key(), endExclusive) < 0);
            }

            @Override
            public KvEntry next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                KvEntry entry = new KvEntry(it.key(), it.value());
                it.next();
                return entry;
            }

            @Override
            public void close() {
                if (open) {
                    open = false;
                    it.close();
                }
            }
        };
    }

    @Override
    public void syncWal() throws IOException {
        ensureOpen();
        try {
            db.syncWal();
        } catch (RocksDBException e) {
            throw new IOException(e);
        }
    }

    @Override
    public Stats stats() {
        return stats;
    }

    @Override
    public Map<String, Long> counters() {
        return Map.of(
                "user_bytes", statistics.getTickerCount(TickerType.BYTES_WRITTEN),
                "wal_bytes", statistics.getTickerCount(TickerType.WAL_FILE_BYTES),
                "wal_syncs", statistics.getTickerCount(TickerType.WAL_FILE_SYNCED),
                "flush_bytes", statistics.getTickerCount(TickerType.FLUSH_WRITE_BYTES),
                "compaction_written_bytes_l0", statistics.getTickerCount(TickerType.COMPACT_WRITE_BYTES));
    }

    /** Waits until no compaction is running or pending. */
    @Override
    public void awaitIdle() throws Exception {
        while (db.getLongProperty("rocksdb.num-running-compactions") > 0
                || db.getLongProperty("rocksdb.compaction-pending") > 0
                || db.getLongProperty("rocksdb.num-running-flushes") > 0) {
            Thread.sleep(10);
        }
    }

    /** Flushes the memtable to a table and waits for it. */
    @Override
    public void flush() throws Exception {
        try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
            db.flush(flush);
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (syncer != null) {
            stopSyncer.countDown();
            try {
                syncer.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            db.syncWal();
        } catch (RocksDBException e) {
            stats.recordBackgroundError(e);
        }
        db.close();
        writeOptions.close();
        syncedWrite.close();
        closeNative();
    }

    private void closeNative() {
        options.close();
        statistics.close();
        if (cache != null) {
            cache.close();
        }
        if (bloom != null) {
            bloom.close();
        }
    }

    private Thread startSyncer(long intervalMillis) {
        return Thread.ofPlatform().name("rocks-sync").daemon().start(() -> {
            try {
                while (!stopSyncer.await(intervalMillis, TimeUnit.MILLISECONDS)) {
                    db.syncWal();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RocksDBException e) {
                stats.recordBackgroundError(e);
            }
        });
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("store is closed");
        }
    }
}
