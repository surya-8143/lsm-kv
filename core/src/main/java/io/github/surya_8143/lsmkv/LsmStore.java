package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.cache.BlockKey;
import io.github.surya_8143.lsmkv.cache.ShardedLruCache;
import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.FileNames.FileType;
import io.github.surya_8143.lsmkv.env.FileNames.ParsedName;
import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.iterator.LevelIterator;
import io.github.surya_8143.lsmkv.iterator.MergingIterator;
import io.github.surya_8143.lsmkv.iterator.RangeIterator;
import io.github.surya_8143.lsmkv.iterator.SortedArrayIterator;
import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.memtable.MemTableIterator;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.sstable.Block;
import io.github.surya_8143.lsmkv.sstable.TableBuilder;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.SuperVersion;
import io.github.surya_8143.lsmkv.version.TableCache;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import io.github.surya_8143.lsmkv.version.VersionSet;
import io.github.surya_8143.lsmkv.wal.LogReader;
import io.github.surya_8143.lsmkv.wal.LogWriter;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import io.github.surya_8143.lsmkv.wal.WriteQueue;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * The LSM-tree key-value store.
 *
 * <p><strong>Phase 3: a persistent store.</strong> Writes go to the write-ahead log and then the
 * memtable. When the memtable outgrows {@code memtableSize}, the commit leader <em>rotates</em>: it
 * starts a new log, freezes the memtable as the immutable memtable, writes it out as a level-0
 * table, records the table and the new log number in the MANIFEST, and deletes logs that are no
 * longer needed. The flush is synchronous for now; Phase 5 moves it to a background thread.
 *
 * <p>Reads pin the current {@link SuperVersion} (memtable, immutable memtable, table version) and look
 * newest to oldest: memtable, immutable memtable, level-0 tables newest first, then at most one table
 * per deeper level, skipping tables whose key range excludes the key. The first answer wins, and a
 * tombstone means "not found". Scans merge every source with a {@link MergingIterator}. Because the
 * pinned super version holds references on its tables, a table replaced in the meantime stays open
 * until the read finishes.
 *
 * <p>Concurrency: writes go through a {@link WriteQueue} (group commit), so the log, the memtable
 * and flushes have one writer at a time. A read-write lock guards the active memtable (readers share
 * it, the commit leader takes it to apply a group or swap memtables); immutable memtables and tables
 * are read without it. Any failure to write the log, a table or the MANIFEST is sticky: later writes
 * fail fast while reads keep working, and recovery picks up from the last durable state.
 */
public final class LsmStore implements KvStore {

    private static final System.Logger LOG = System.getLogger(LsmStore.class.getName());

    private final Path dir;
    private final Options options;
    private final Env env;
    private final Stats stats;
    private final DirLock dirLock;
    private final VersionSet versions;
    private final TableCache tableCache;
    private final ReentrantReadWriteLock memLock = new ReentrantReadWriteLock();
    private MemTable mem = new MemTable();
    private MemTable imm;
    private final Object svLock = new Object();
    private SuperVersion superVersion;
    private final ReentrantLock walLock = new ReentrantLock();
    private LogWriter log;
    private final WriteQueue writeQueue;
    private final Thread periodicSyncer;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile IOException writeFailure;

    private LsmStore(Path dir, Options options, Stats stats, DirLock dirLock, VersionSet versions,
                     TableCache tableCache, LogWriter log) {
        this.dir = dir;
        this.options = options;
        this.env = options.env();
        this.stats = stats;
        this.dirLock = dirLock;
        this.versions = versions;
        this.tableCache = tableCache;
        this.log = log;
        this.superVersion = new SuperVersion(mem, null, versions.acquireCurrent());
        this.writeQueue = new WriteQueue(new Committer());
        this.periodicSyncer = options.syncPolicy() instanceof SyncPolicy.Periodic(Duration interval)
                ? startPeriodicSync(interval) : null;
    }

    /**
     * Opens the store in {@code dir}, creating it if needed, and recovers its state.
     *
     * <ol>
     *   <li>Lock the directory; delete a leftover {@code MANIFEST.tmp}; load the MANIFEST.</li>
     *   <li>Make sure new file numbers exceed every number on disk.</li>
     *   <li>Open every table the MANIFEST lists, verifying footers and indexes.</li>
     *   <li>Replay every log at or above the MANIFEST's log number, in order, flushing to level 0
     *       whenever the memtable fills. Only the newest log may end in a torn tail.</li>
     *   <li>Flush what's left and write a MANIFEST pointing at a fresh log number.</li>
     *   <li>Start the new log, then delete obsolete logs and orphaned tables.</li>
     * </ol>
     *
     * @throws IOException if the directory is locked, or a file is missing or unreadable
     * @throws CorruptionException if a table, the MANIFEST or a log is damaged
     */
    public static LsmStore open(Path dir, Options options) throws IOException {
        Objects.requireNonNull(dir, "dir");
        Objects.requireNonNull(options, "options");
        Env env = options.env();
        env.createDirs(dir);
        DirLock lock = env.lock(FileNames.lock(dir));
        Stats stats = new Stats();
        // Weight = block bytes plus a rough per-entry overhead (node, key, map entry). Shards get at
        // least 64 KiB each so that every shard can hold a reasonable number of blocks.
        ShardedLruCache<BlockKey, Block> blockCache = options.blockCacheBytes() == 0 ? null
                : new ShardedLruCache<>(options.blockCacheBytes(),
                        ShardedLruCache.shardsFor(options.blockCacheBytes(), 64 * 1024),
                        block -> block.size() + 96L, stats::recordCacheEviction);
        TableCache tables = new TableCache(env, dir, stats, blockCache);
        VersionSet versions = new VersionSet(env, dir, options.maxLevels(), tables, options.paranoidChecks());
        LogWriter log = null;
        try {
            versions.recover();
            List<ParsedName> files = storeFiles(env, dir);
            files.forEach(f -> versions.markFileNumberUsed(f.number()));

            List<Long> logs = files.stream()
                    .filter(f -> f.type() == FileType.LOG && f.number() >= versions.logNumber())
                    .map(ParsedName::number).sorted().toList();
            Recovery recovery = new Recovery(env, dir, options, versions, stats);
            for (int i = 0; i < logs.size(); i++) {
                recovery.replay(FileNames.logFile(dir, logs.get(i)), i == logs.size() - 1);
            }
            recovery.flush();
            long newLogNumber = versions.newFileNumber();
            versions.logAndApply(recovery.edit.setLogNumber(newLogNumber));

            log = new LogWriter(env.newWritableFile(FileNames.logFile(dir, newLogNumber)));
            // On Linux, fsyncing the log later doesn't persist its directory entry; this does.
            env.syncDir(dir);
            deleteObsoleteFiles(env, dir, versions, true);
            LsmStore store = new LsmStore(dir, options, stats, lock, versions, tables, log);
            LOG.log(Level.DEBUG, "opened {0}: replayed {1} logs, {2} tables, writing log {3}",
                    dir, logs.size(), versions.current().totalFiles(), newLogNumber);
            return store;
        } catch (IOException | RuntimeException e) {
            closeQuietly(log, e);
            closeQuietly(versions::close, e);
            closeQuietly(lock, e);
            throw e;
        }
    }

    private static List<ParsedName> storeFiles(Env env, Path dir) throws IOException {
        List<ParsedName> names = new ArrayList<>();
        for (Path file : env.list(dir)) {
            FileNames.parse(file.getFileName().toString()).ifPresent(names::add);
        }
        return names;
    }

    /** Replays logs into a memtable during open, flushing it to level 0 whenever it fills. */
    private static final class Recovery {
        final Env env;
        final Path dir;
        final Options options;
        final VersionSet versions;
        final Stats stats;
        final VersionEdit edit = new VersionEdit();
        MemTable mem = new MemTable();

        Recovery(Env env, Path dir, Options options, VersionSet versions, Stats stats) {
            this.env = env;
            this.dir = dir;
            this.options = options;
            this.versions = versions;
            this.stats = stats;
        }

        void replay(Path path, boolean newest) throws IOException {
            LogReader reader = LogReader.open(env, path, options.paranoidChecks());
            for (byte[] record; (record = reader.next()) != null; ) {
                applyTo(mem, WriteBatch.decode(record));
                if (mem.approximateBytes() >= options.memtableSize()) {
                    flush();
                }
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

        void flush() throws IOException {
            if (mem.isEmpty()) {
                return;
            }
            FileMeta meta = writeLevel0Table(env, dir, options, versions.newFileNumber(), mem);
            edit.addFile(0, meta);
            stats.recordFlush(meta.size());
            mem = new MemTable();
        }
    }

    /** Writes {@code table}'s entries, tombstones included, as table number {@code number}. */
    private static FileMeta writeLevel0Table(Env env, Path dir, Options options, long number, MemTable table)
            throws IOException {
        TableBuilder builder = TableBuilder.create(env, FileNames.tableFile(dir, number), number, options);
        try {
            MemTableIterator it = table.iterator();
            for (it.seekToFirst(); it.isValid(); it.next()) {
                builder.add(it.key(), it.value());
            }
            return builder.finish();
        } catch (IOException | RuntimeException e) {
            try {
                builder.abandon();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private static void applyTo(MemTable table, WriteBatch batch) {
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                table.put(key, value);
            }

            @Override
            public void delete(byte[] key) {
                table.delete(key);
            }
        });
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
        throwIfFailed();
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
        stats.recordGet();
        SuperVersion sv = acquireSuperVersion();
        try {
            Value value;
            memLock.readLock().lock();
            try {
                value = sv.mem().get(key);
            } finally {
                memLock.readLock().unlock();
            }
            if (value != null) {
                stats.recordGetFromMemtable();
                return valueOf(value);
            }
            if (sv.imm() != null) {
                value = sv.imm().get(key);
                if (value != null) {
                    stats.recordGetFromImmutable();
                    return valueOf(value);
                }
            }
            Version version = sv.version();
            for (TableHandle table : version.handles(0)) {
                if (table.meta().mayContain(key)) {
                    value = table.reader().get(key);
                    if (value != null) {
                        stats.recordGetFromLevel(0);
                        return valueOf(value);
                    }
                }
            }
            for (int level = 1; level < version.numLevels(); level++) {
                TableHandle table = findTable(version.handles(level), key);
                if (table != null) {
                    value = table.reader().get(key);
                    if (value != null) {
                        stats.recordGetFromLevel(level);
                        return valueOf(value);
                    }
                }
            }
            stats.recordGetMiss();
            return null;
        } finally {
            sv.unref();
        }
    }

    /**
     * Returns the one table of a sorted, non-overlapping level whose range covers {@code key}, or
     * {@code null}: a binary search for the first table whose largest key is {@code >= key}.
     */
    private static TableHandle findTable(List<TableHandle> level, byte[] key) {
        int lo = 0;
        int hi = level.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (Bytes.compare(level.get(mid).meta().largest(), key) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo == level.size()) {
            return null;
        }
        TableHandle candidate = level.get(lo);
        return Bytes.compare(candidate.meta().smallest(), key) <= 0 ? candidate : null;
    }

    private static byte[] valueOf(Value value) {
        return value.tombstone() ? null : value.bytes().clone();
    }

    /**
     * {@inheritDoc}
     *
     * <p>The iterator sees the store as of this call. It pins the current super version, so the
     * tables it reads stay open, and on disk, until it is closed, even if a flush or compaction
     * replaces them; it reads them lazily. The active memtable's part of the range is copied while
     * holding the memtable lock (writers may change the memtable meanwhile; Phase 5.4 removes the
     * copy). Close iterators before closing the store: an open one keeps its tables open.
     */
    @Override
    public KvIterator scan(byte[] startInclusive, byte[] endExclusive) throws IOException {
        ensureOpen();
        SuperVersion sv = acquireSuperVersion();
        try {
            List<InternalIterator> sources = new ArrayList<>();
            memLock.readLock().lock();
            try {
                sources.add(SortedArrayIterator.copyOf(sv.mem().iterator(), startInclusive, endExclusive));
            } finally {
                memLock.readLock().unlock();
            }
            if (sv.imm() != null) {
                sources.add(sv.imm().iterator());
            }
            Version version = sv.version();
            for (TableHandle table : version.handles(0)) {
                sources.add(table.reader().iterator());
            }
            for (int level = 1; level < version.numLevels(); level++) {
                if (!version.handles(level).isEmpty()) {
                    sources.add(new LevelIterator(version.handles(level)));
                }
            }
            RangeIterator range = new RangeIterator(new MergingIterator(sources), startInclusive, endExclusive);
            stats.recordScan();
            return new StoreIterator(range, sv, stats);
        } catch (IOException | RuntimeException e) {
            sv.unref();
            throw e;
        }
    }

    /** Pins the current super version; the caller must {@link SuperVersion#unref()} it. */
    private SuperVersion acquireSuperVersion() {
        synchronized (svLock) {
            superVersion.ref();
            return superVersion;
        }
    }

    /**
     * Makes the current memtables and table version the super version readers see, and releases the
     * store's reference to the old one. Called by the thread that changed {@code mem}, {@code imm} or
     * the version, with the write queue held.
     */
    private void installSuperVersion() {
        SuperVersion next = new SuperVersion(mem, imm, versions.acquireCurrent());
        SuperVersion previous;
        synchronized (svLock) {
            previous = superVersion;
            superVersion = next;
        }
        previous.unref();
    }

    @Override
    public void syncWal() throws IOException {
        ensureOpen();
        throwIfFailed();
        syncLog();
    }

    @Override
    public Stats stats() {
        return stats;
    }

    /** Flushes the memtable to a level-0 table now, if it holds anything. For tests. */
    public void flushForTesting() throws IOException {
        ensureOpen();
        writeQueue.exclusive(() -> {
            throwIfFailed();
            if (!mem.isEmpty()) {
                rotateAndFlush();
            }
        });
    }

    /** Returns the current table layout. For tests and tools. */
    public Version versionForTesting() {
        return versions.current();
    }

    /**
     * Returns how many scan iterators, across every store in this JVM, are neither closed nor yet
     * reclaimed by the leak cleaner. For tests.
     */
    public static long openIteratorsForTesting() {
        return StoreIterator.openCount();
    }

    /** Returns how many table handles are open; zero after close. For tests. */
    public int openTablesForTesting() {
        return tableCache.openHandles();
    }

    /**
     * Waits for queued writes, syncs and closes the log, flushes the memtable so the next open has
     * nothing to replay, and releases the directory lock. After a write failure the sync and flush
     * are skipped: recovery will replay whatever reached the log.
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
                    if (writeFailure == null) {
                        log.sync();
                        stats.recordWalSync();
                    }
                    log.close();
                } finally {
                    walLock.unlock();
                }
                if (writeFailure == null && !mem.isEmpty()) {
                    swapMemtables();
                    // No new log: every log below this fresh number is now obsolete.
                    flushImmutable(versions.newFileNumber());
                }
            });
        } catch (IOException e) {
            failure = e;
        }
        // Release the store's references; each table closes once no reader holds it any more.
        // Nothing is obsolete at this point, so no file is deleted.
        synchronized (svLock) {
            superVersion.unref();
        }
        versions.close();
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

    /** The group-commit leader's work: make room, then log first and memtable second. */
    private final class Committer implements WriteQueue.Committer {

        @Override
        public void makeRoomForWrite() throws IOException {
            throwIfFailed();
            if (mem.approximateBytes() >= options.memtableSize()) {
                rotateAndFlush();
            }
        }

        @Override
        public void commit(WriteBatch group, boolean sync) throws IOException {
            byte[] record = group.encode();
            walLock.lock();
            try {
                throwIfFailed();
                log.addRecord(record);
                stats.recordWalRecord(record.length + FramedRecord.HEADER_BYTES);
                CrashPoints.hit("wal.after-append");
                if (sync) {
                    log.sync();
                    stats.recordWalSync();
                    CrashPoints.hit("wal.after-sync");
                }
            } catch (IOException e) {
                writeFailure = e;
                throw e;
            } finally {
                walLock.unlock();
            }

            memLock.writeLock().lock();
            try {
                applyTo(mem, group);
            } finally {
                memLock.writeLock().unlock();
            }
        }
    }

    /**
     * Starts a new log, freezes the memtable and flushes it. Runs with the write queue held (as the
     * commit leader or an exclusive action), so no commit overlaps it.
     */
    private void rotateAndFlush() throws IOException {
        try {
            long newLogNumber = versions.newFileNumber();
            LogWriter newLog = new LogWriter(env.newWritableFile(FileNames.logFile(dir, newLogNumber)));
            try {
                env.syncDir(dir);
                walLock.lock();
                try {
                    log.sync();
                    stats.recordWalSync();
                    log.close();
                    log = newLog;
                } finally {
                    walLock.unlock();
                }
            } catch (IOException | RuntimeException e) {
                closeQuietly(newLog, e);
                throw e;
            }
            swapMemtables();
            flushImmutable(newLogNumber);
        } catch (IOException e) {
            writeFailure = e;
            throw e;
        }
    }

    private void swapMemtables() {
        memLock.writeLock().lock();
        try {
            imm = mem;
            mem = new MemTable();
        } finally {
            memLock.writeLock().unlock();
        }
        installSuperVersion();
    }

    /**
     * Writes the immutable memtable as a level-0 table and installs it with {@code logNumberAfter},
     * the first log whose contents are not in any table. The order is what makes a crash at any point
     * safe: table written and synced, then the MANIFEST that refers to it, then the old logs deleted.
     */
    private void flushImmutable(long logNumberAfter) throws IOException {
        FileMeta meta = writeLevel0Table(env, dir, options, versions.newFileNumber(), imm);
        CrashPoints.hit("flush.after-table-write");
        versions.logAndApply(new VersionEdit().addFile(0, meta).setLogNumber(logNumberAfter));
        CrashPoints.hit("flush.after-manifest");
        imm = null;
        installSuperVersion();
        stats.recordFlush(meta.size());
        deleteObsoleteFiles(env, dir, versions, false);
    }

    /**
     * Deletes logs older than the MANIFEST's log number (their contents are in tables). With
     * {@code orphanTables}, which only recovery may use, also deletes tables the MANIFEST doesn't list:
     * left by a crash between writing a table and recording it. At runtime such a table may be a flush
     * or compaction output about to be recorded, and replaced tables are deleted by their handles once
     * no reader holds them.
     */
    private static void deleteObsoleteFiles(Env env, Path dir, VersionSet versions, boolean orphanTables)
            throws IOException {
        Set<Long> live = new HashSet<>();
        versions.current().allFiles().forEach(f -> live.add(f.file().number()));
        long oldestNeededLog = versions.logNumber();
        for (Path path : env.list(dir)) {
            Optional<ParsedName> name = FileNames.parse(path.getFileName().toString());
            if (name.isEmpty()) {
                continue;
            }
            ParsedName n = name.get();
            if (n.type() == FileType.LOG && n.number() < oldestNeededLog) {
                env.delete(path);
            } else if (orphanTables && n.type() == FileType.TABLE && !live.contains(n.number())) {
                env.delete(path);
            }
        }
    }

    private void syncLog() throws IOException {
        walLock.lock();
        try {
            throwIfFailed();
            log.sync();
            stats.recordWalSync();
        } catch (IOException e) {
            writeFailure = e;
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
                if (closed.get() || writeFailure != null) {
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

    private void throwIfFailed() throws IOException {
        IOException failure = writeFailure;
        if (failure != null) {
            throw new IOException("writes are disabled after a failure: " + failure.getMessage(), failure);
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
}
