package io.github.surya_8143.lsmkv.bench.baseline;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.WriteOptions;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.util.VarInt;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A baseline store in the style of Bitcask (Riak's storage engine): one append-only data file and an
 * in-memory hash index from every key to where its latest value sits in the file.
 *
 * <p>A write appends one record, a {@link FramedRecord} (CRC32C, length) around the batch's
 * {@link WriteBatch#encode() encoding}, and then points the index at each value. A read is one index
 * lookup plus one positional read: no levels, no Bloom filters, no merging. Opening the store reads the
 * whole file to rebuild the index; the first record that is incomplete or fails its checksum ends the
 * log (a torn tail from a crash) and the file is cut there.
 *
 * <p>What it deliberately lacks, which is what it is here to show:
 * <ul>
 *   <li><strong>No merge.</strong> Overwritten and deleted values stay in the file forever, so space
 *       amplification grows with every overwrite (real Bitcask merges files in the background).</li>
 *   <li><strong>No ordered scans</strong>: a hash index has no key order. {@link #scan} throws.</li>
 *   <li><strong>The whole key set lives in memory</strong>, with tens of bytes of overhead per key.</li>
 *   <li><strong>No group commit</strong>: with {@link SyncPolicy.EveryWrite} each write fsyncs on its
 *       own, one after another.</li>
 * </ul>
 * Readers running during a multi-key batch may see some of its keys updated before others; a batch is
 * atomic on disk and through recovery. Thread-safe: writes are serialized, reads run concurrently.
 */
public final class BitcaskStore implements KvStore, BenchCounters {

    /** The data file's name inside the store's directory. */
    public static final String DATA_FILE = "bitcask.data";

    private record Key(byte[] bytes) {
        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && Arrays.equals(bytes, k.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(bytes);
        }
    }

    private record Location(long offset, int length) {}

    private final FileChannel file;
    private final SyncPolicy policy;
    private final Map<Key, Location> index = new ConcurrentHashMap<>();
    private final ReentrantLock writeLock = new ReentrantLock();
    private final Stats stats = new Stats();
    private final AtomicLong userBytes = new AtomicLong();
    private final AtomicLong appendedBytes = new AtomicLong();
    private final AtomicLong syncs = new AtomicLong();
    private final CountDownLatch stopSyncer = new CountDownLatch(1);
    private final Thread syncer;
    private long end;
    private volatile boolean closed;

    private BitcaskStore(FileChannel file, long end, SyncPolicy policy) {
        this.file = file;
        this.end = end;
        this.policy = policy;
        this.syncer = policy instanceof SyncPolicy.Periodic(var interval) ? startSyncer(interval.toMillis()) : null;
    }

    /** Opens (or creates) the store in {@code dir}, rebuilding the index from the data file. */
    public static BitcaskStore open(Path dir, SyncPolicy policy) throws IOException {
        Objects.requireNonNull(policy, "policy");
        Files.createDirectories(dir);
        FileChannel file = FileChannel.open(dir.resolve(DATA_FILE), StandardOpenOption.CREATE,
                StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            Map<Key, Location> recovered = new HashMap<>();
            long end = recover(file, recovered);
            BitcaskStore store = new BitcaskStore(file, end, policy);
            store.index.putAll(recovered);
            return store;
        } catch (IOException | RuntimeException e) {
            file.close();
            throw e;
        }
    }

    /** Replays every intact record into {@code index}; cuts the file after the last one and returns its end. */
    private static long recover(FileChannel file, Map<Key, Location> index) throws IOException {
        long size = file.size();
        long at = 0;
        ByteBuffer header = ByteBuffer.allocate(FramedRecord.HEADER_BYTES);
        while (at + FramedRecord.HEADER_BYTES <= size) {
            header.clear();
            readFully(file, header, at);
            int length = header.getInt(4);
            if (length < 0 || length > FramedRecord.MAX_PAYLOAD_BYTES || at + FramedRecord.HEADER_BYTES + length > size) {
                break;
            }
            ByteBuffer frame = ByteBuffer.allocate(FramedRecord.HEADER_BYTES + length);
            readFully(file, frame, at);
            byte[] payload;
            try {
                payload = FramedRecord.decode(frame.array());
                applyToIndex(payload, at, index);
            } catch (CorruptionException e) {
                break;
            }
            at += frame.capacity();
        }
        if (at < size) {
            file.truncate(at);
            file.force(true);
        }
        return at;
    }

    /**
     * Applies a record's batch to the index: each put points at its value's bytes in the file, each
     * delete removes its key. The walk follows {@link WriteBatch}'s encoding.
     */
    private static void applyToIndex(byte[] payload, long recordStart, Map<Key, Location> index)
            throws CorruptionException {
        WriteBatch.decode(payload); // validates the whole encoding before anything is applied
        ByteBuffer in = ByteBuffer.wrap(payload);
        int count = in.getInt();
        long base = recordStart + FramedRecord.HEADER_BYTES;
        for (int i = 0; i < count; i++) {
            byte type = in.get();
            byte[] key = new byte[VarInt.readInt(in)];
            in.get(key);
            if (type == 1) {
                int length = VarInt.readInt(in);
                index.put(new Key(key), new Location(base + in.position(), length));
                in.position(in.position() + length);
            } else {
                index.remove(new Key(key));
            }
        }
    }

    @Override
    public void put(byte[] key, byte[] value) throws IOException {
        write(new WriteBatch().put(key, value), WriteOptions.DEFAULT);
    }

    @Override
    public void delete(byte[] key) throws IOException {
        write(new WriteBatch().delete(key), WriteOptions.DEFAULT);
    }

    @Override
    public void write(WriteBatch batch) throws IOException {
        write(batch, WriteOptions.DEFAULT);
    }

    @Override
    public void write(WriteBatch batch, WriteOptions options) throws IOException {
        ensureOpen();
        if (batch.isEmpty()) {
            return;
        }
        byte[] payload = batch.encode();
        byte[] frame = FramedRecord.encode(payload);
        long[] user = {0};
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                user[0] += key.length + value.length;
            }

            @Override
            public void delete(byte[] key) {
                user[0] += key.length;
            }
        });
        writeLock.lock();
        try {
            ensureOpen();
            long at = end;
            ByteBuffer buf = ByteBuffer.wrap(frame);
            while (buf.hasRemaining()) {
                file.write(buf, at + buf.position());
            }
            end += frame.length;
            if (options.sync() || policy instanceof SyncPolicy.EveryWrite) {
                file.force(false);
                syncs.incrementAndGet();
            }
            try {
                applyToIndex(payload, at, index);
            } catch (CorruptionException e) {
                throw new AssertionError("a batch failed to decode its own encoding", e);
            }
        } finally {
            writeLock.unlock();
        }
        userBytes.addAndGet(user[0]);
        appendedBytes.addAndGet(frame.length);
    }

    @Override
    public byte[] get(byte[] key) throws IOException {
        ensureOpen();
        Location at = index.get(new Key(Objects.requireNonNull(key, "key")));
        if (at == null) {
            return null;
        }
        ByteBuffer value = ByteBuffer.allocate(at.length());
        readFully(file, value, at.offset());
        return value.array();
    }

    /** Unsupported: a hash index has no key order. */
    @Override
    public KvIterator scan(byte[] startInclusive, byte[] endExclusive) {
        throw new UnsupportedOperationException("BitcaskStore has no ordered index, so it can't scan");
    }

    @Override
    public void syncWal() throws IOException {
        ensureOpen();
        file.force(false);
        syncs.incrementAndGet();
    }

    @Override
    public Stats stats() {
        return stats;
    }

    /** Keys and value bytes put by users; the data file's bytes, all of them written once. */
    @Override
    public Map<String, Long> counters() {
        return Map.of("user_bytes", userBytes.get(), "flush_bytes", appendedBytes.get(), "wal_syncs", syncs.get());
    }

    /** The number of live keys. */
    public int size() {
        return index.size();
    }

    @Override
    public void close() throws IOException {
        writeLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
        } finally {
            writeLock.unlock();
        }
        if (syncer != null) {
            // Not interrupt(): interrupting a thread inside FileChannel.force closes the channel.
            stopSyncer.countDown();
            try {
                syncer.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            file.force(false);
        } finally {
            file.close();
        }
    }

    private Thread startSyncer(long intervalMillis) {
        return Thread.ofPlatform().name("bitcask-sync").daemon().start(() -> {
            while (true) {
                try {
                    if (stopSyncer.await(intervalMillis, TimeUnit.MILLISECONDS)) {
                        return;
                    }
                    file.force(false);
                    syncs.incrementAndGet();
                } catch (InterruptedException e) {
                    return;
                } catch (IOException e) {
                    if (!closed) {
                        stats.recordBackgroundError(e);
                    }
                    return;
                }
            }
        });
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("store is closed");
        }
    }

    private static void readFully(FileChannel file, ByteBuffer dst, long position) throws IOException {
        while (dst.hasRemaining()) {
            int n = file.read(dst, position + dst.position());
            if (n < 0) {
                throw new IOException("unexpected end of the data file at " + (position + dst.position()));
            }
        }
    }
}
