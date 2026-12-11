package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.FileNames.FileType;
import io.github.surya_8143.lsmkv.env.FileNames.ParsedName;
import io.github.surya_8143.lsmkv.iterator.RangeIterator;
import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.wal.LogReader;
import io.github.surya_8143.lsmkv.wal.LogWriter;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import io.github.surya_8143.lsmkv.wal.WriteQueue;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * The LSM-tree key-value store.
 *
 * <p><strong>Phase 2 (v1): durable through a write-ahead log.</strong> Every write is appended to
 * the log, and fsynced according to the {@link SyncPolicy}, before it is applied to the memtable and
 * acknowledged: the <em>write-ahead rule</em>. On {@link #open}, the store replays every log in
 * file-number order to rebuild the memtable, then starts a new log. All data still lives in memory;
 * flushing to on-disk tables, and deleting old logs, arrive in Phase 3.
 *
 * <p>Concurrency: writes go through a {@link WriteQueue} (group commit), so the log and the memtable
 * have one writer at a time. Until Phase 5 the memtable is guarded by a read-write lock: readers
 * share it, and the commit leader takes it exclusively to apply a group. A failure to write or sync
 * the log is <em>sticky</em>: after it, the log's contents are unknown, so every later write fails
 * fast while reads keep working.
 */
public final class LsmStore implements KvStore {

    private static final System.Logger LOG = System.getLogger(LsmStore.class.getName());

    private final Path dir;
    private final Options options;
    private final Stats stats = new Stats();
    private final DirLock dirLock;
    private final MemTable mem;
    private final ReentrantReadWriteLock memLock = new ReentrantReadWriteLock();
    private final ReentrantLock walLock = new ReentrantLock();
    private LogWriter log;
    private final WriteQueue writeQueue;
    private final Thread periodicSyncer;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile IOException walFailure;

    private LsmStore(Path dir, Options options, DirLock dirLock, MemTable mem, LogWriter log) {
        this.dir = dir;
        this.options = options;
        this.dirLock = dirLock;
        this.mem = mem;
        this.log = log;
        this.writeQueue = new WriteQueue(new Committer());
        this.periodicSyncer = options.syncPolicy() instanceof SyncPolicy.Periodic(Duration interval)
                ? startPeriodicSync(interval) : null;
    }

    /**
     * Opens the store in {@code dir}, creating the directory if needed, and recovers every
     * acknowledged write from the logs.
     *
     * @throws IOException if the directory is locked by another process or can't be read
     * @throws CorruptionException if a log is damaged in a way that isn't a torn tail
     */
    public static LsmStore open(Path dir, Options options) throws IOException {
        Objects.requireNonNull(dir, "dir");
        Objects.requireNonNull(options, "options");
        Env env = options.env();
        env.createDirs(dir);
        DirLock lock = env.lock(FileNames.lock(dir));
        LogWriter log = null;
        try {
            List<Long> logNumbers = logNumbers(env, dir);
            MemTable mem = new MemTable();
            for (int i = 0; i < logNumbers.size(); i++) {
                replay(env, FileNames.logFile(dir, logNumbers.get(i)), i == logNumbers.size() - 1, options, mem);
            }
            long newLogNumber = logNumbers.isEmpty() ? 1 : logNumbers.getLast() + 1;
            log = new LogWriter(env.newWritableFile(FileNames.logFile(dir, newLogNumber)));
            // On Linux, fsyncing the log later doesn't persist its directory entry; this does.
            env.syncDir(dir);
            LOG.log(Level.DEBUG, "opened {0}: replayed {1} logs into {2} keys, writing log {3}",
                    dir, logNumbers.size(), mem.size(), newLogNumber);
            return new LsmStore(dir, options, lock, mem, log);
        } catch (IOException | RuntimeException e) {
            closeQuietly(log, e);
            closeQuietly(lock, e);
            throw e;
        }
    }

    private static List<Long> logNumbers(Env env, Path dir) throws IOException {
        List<Long> numbers = new ArrayList<>();
        for (Path file : env.list(dir)) {
            FileNames.parse(file.getFileName().toString())
                    .filter(name -> name.type() == FileType.LOG)
                    .map(ParsedName::number)
                    .ifPresent(numbers::add);
        }
        numbers.sort(null);
        return numbers;
    }

    /**
     * Applies every record of one log to {@code mem}. A torn tail is expected only in the newest log
     * (the one being written when the process stopped) and is truncated so it can't reappear in an
     * older log later. Damage anywhere else is corruption.
     */
    private static void replay(Env env, Path path, boolean newest, Options options, MemTable mem)
            throws IOException {
        LogReader reader = LogReader.open(env, path, options.paranoidChecks());
        for (byte[] record; (record = reader.next()) != null; ) {
            WriteBatch.decode(record).forEach(new WriteBatch.Handler() {
                @Override
                public void put(byte[] key, byte[] value) {
                    mem.put(key, value);
                }

                @Override
                public void delete(byte[] key) {
                    mem.delete(key);
                }
            });
        }
        if (reader.skippedBytes() > 0) {
            LOG.log(Level.WARNING, "{0}: skipped {1} corrupt bytes (paranoidChecks is off)",
                    path.getFileName(), reader.skippedBytes());
        }
        if (reader.stopReason() == LogReader.Stop.END_OF_FILE) {
            return;
        }
        String problem = "%s: bad record (%s) at offset %d".formatted(
                path.getFileName(), reader.stopReason(), reader.lastGoodOffset());
        if (!newest) {
            if (options.paranoidChecks()) {
                throw new CorruptionException(problem + " in a log that is not the newest");
            }
            LOG.log(Level.WARNING, "{0} in a log that is not the newest; ignoring the rest of it", problem);
            return;
        }
        LOG.log(Level.INFO, "{0}: truncating the torn tail", problem);
        env.truncate(path, reader.lastGoodOffset());
    }

    @Override
    public void put(byte[] key, byte[] value) throws IOException {
        write(new WriteBatch().put(key, value));
    }

    @Override
    public void delete(byte[] key) throws IOException {
        write(new WriteBatch().delete(key));
    }

    @Override
    public void write(WriteBatch batch) throws IOException {
        write(batch, WriteOptions.DEFAULT);
    }

    @Override
    public void write(WriteBatch batch, WriteOptions writeOptions) throws IOException {
        Objects.requireNonNull(batch, "batch");
        Objects.requireNonNull(writeOptions, "writeOptions");
        int[] counts = validate(batch);
        ensureOpen();
        throwIfWalFailed();
        writeQueue.write(batch, writeOptions.sync() || options.syncPolicy().syncsEveryWrite());
        for (int i = 0; i < counts[0]; i++) {
            stats.recordPut();
        }
        for (int i = 0; i < counts[1]; i++) {
            stats.recordDelete();
        }
        stats.recordWriteBatch();
    }

    /** Validates every operation before anything is written; returns {puts, deletes}. */
    private int[] validate(WriteBatch batch) {
        if (batch.approximateSize() > FramedRecord.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("write batch is %d bytes; the limit is %d"
                    .formatted(batch.approximateSize(), FramedRecord.MAX_PAYLOAD_BYTES));
        }
        int[] counts = new int[2];
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                validateKey(key);
                validateValue(value);
                counts[0]++;
            }

            @Override
            public void delete(byte[] key) {
                validateKey(key);
                counts[1]++;
            }
        });
        return counts;
    }

    @Override
    public byte[] get(byte[] key) throws IOException {
        validateKey(key);
        ensureOpen();
        Value value;
        memLock.readLock().lock();
        try {
            value = mem.get(key);
        } finally {
            memLock.readLock().unlock();
        }
        stats.recordGet();
        if (value == null) {
            stats.recordGetMiss();
            return null;
        }
        stats.recordGetFromMemtable();
        return value.tombstone() ? null : value.bytes().clone();
    }

    @Override
    public KvIterator scan(byte[] startInclusive, byte[] endExclusive) throws IOException {
        ensureOpen();
        List<KvEntry> entries = new ArrayList<>();
        memLock.readLock().lock();
        try (RangeIterator range = new RangeIterator(mem.iterator(), startInclusive, endExclusive)) {
            range.forEachRemaining(entries::add);
        } finally {
            memLock.readLock().unlock();
        }
        stats.recordScan();
        return new SnapshotIterator(entries);
    }

    @Override
    public void syncWal() throws IOException {
        ensureOpen();
        throwIfWalFailed();
        syncLog();
    }

    @Override
    public Stats stats() {
        return stats;
    }

    /**
     * Waits for queued writes, syncs and closes the log, and releases the directory lock. After a
     * log failure the final sync is skipped: the log's state is unknown, and the failure was already
     * reported to the writers involved.
     */
    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (periodicSyncer != null) {
            periodicSyncer.interrupt();
            try {
                periodicSyncer.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        IOException failure = null;
        try {
            writeQueue.close(() -> {
                walLock.lock();
                try {
                    if (walFailure == null) {
                        log.sync();
                        stats.recordWalSync();
                    }
                    log.close();
                } finally {
                    walLock.unlock();
                }
            });
        } catch (IOException e) {
            failure = e;
        }
        try {
            dirLock.close();
        } catch (IOException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        LOG.log(Level.DEBUG, "closed {0}", dir);
        if (failure != null) {
            throw failure;
        }
    }

    /** The group-commit leader's work: log first, then memtable. */
    private final class Committer implements WriteQueue.Committer {

        @Override
        public void makeRoomForWrite() throws IOException {
            throwIfWalFailed();
        }

        @Override
        public void commit(WriteBatch group, boolean sync) throws IOException {
            byte[] record = group.encode();
            walLock.lock();
            try {
                throwIfWalFailed();
                log.addRecord(record);
                stats.recordWalRecord(record.length + FramedRecord.HEADER_BYTES);
                CrashPoints.hit("wal.after-append");
                if (sync) {
                    log.sync();
                    stats.recordWalSync();
                    CrashPoints.hit("wal.after-sync");
                }
            } catch (IOException e) {
                walFailure = e;
                throw e;
            } finally {
                walLock.unlock();
            }

            memLock.writeLock().lock();
            try {
                group.forEach(new WriteBatch.Handler() {
                    @Override
                    public void put(byte[] key, byte[] value) {
                        mem.put(key, value);
                    }

                    @Override
                    public void delete(byte[] key) {
                        mem.delete(key);
                    }
                });
            } finally {
                memLock.writeLock().unlock();
            }
        }
    }

    private void syncLog() throws IOException {
        walLock.lock();
        try {
            throwIfWalFailed();
            log.sync();
            stats.recordWalSync();
        } catch (IOException e) {
            walFailure = e;
            throw e;
        } finally {
            walLock.unlock();
        }
    }

    private Thread startPeriodicSync(Duration interval) {
        return Thread.ofPlatform().daemon().name("lsmkv-wal-sync").start(() -> {
            while (!closed.get()) {
                try {
                    Thread.sleep(interval);
                } catch (InterruptedException e) {
                    return;
                }
                if (closed.get() || walFailure != null) {
                    return;
                }
                try {
                    syncLog();
                } catch (IOException e) {
                    LOG.log(Level.ERROR, "periodic log sync failed; further writes will be rejected", e);
                    return;
                }
            }
        });
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("store is closed");
        }
    }

    private void throwIfWalFailed() throws IOException {
        IOException failure = walFailure;
        if (failure != null) {
            throw new IOException("writes are disabled after a write-ahead log failure: " + failure.getMessage(), failure);
        }
    }

    private void validateKey(byte[] key) {
        Objects.requireNonNull(key, "key");
        if (key.length == 0) {
            throw new IllegalArgumentException("key must not be empty");
        }
        if (key.length > options.maxKeySize()) {
            throw new IllegalArgumentException(
                    "key is %d bytes; the limit is %d".formatted(key.length, options.maxKeySize()));
        }
    }

    private void validateValue(byte[] value) {
        Objects.requireNonNull(value, "value");
        if (value.length > options.maxValueSize()) {
            throw new IllegalArgumentException(
                    "value is %d bytes; the limit is %d".formatted(value.length, options.maxValueSize()));
        }
    }

    private static void closeQuietly(AutoCloseable resource, Exception primary) {
        if (resource == null) {
            return;
        }
        try {
            resource.close();
        } catch (Exception e) {
            primary.addSuppressed(e);
        }
    }

    /** Iterates entries a scan copied out of the memtable while holding the read lock. */
    private static final class SnapshotIterator implements KvIterator {
        private Iterator<KvEntry> entries;

        SnapshotIterator(List<KvEntry> entries) {
            this.entries = entries.iterator();
        }

        @Override
        public boolean hasNext() {
            return entries != null && entries.hasNext();
        }

        @Override
        public KvEntry next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return entries.next();
        }

        @Override
        public void close() {
            entries = null;
        }
    }
}
