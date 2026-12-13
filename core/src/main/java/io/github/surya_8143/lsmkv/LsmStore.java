package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.cache.BlockKey;
import io.github.surya_8143.lsmkv.cache.ShardedLruCache;
import io.github.surya_8143.lsmkv.compaction.Compaction;
import io.github.surya_8143.lsmkv.compaction.CompactionJob;
import io.github.surya_8143.lsmkv.compaction.CompactionPicker;
import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.FileNames.FileType;
import io.github.surya_8143.lsmkv.env.FileNames.ParsedName;
import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.iterator.LevelIterator;
import io.github.surya_8143.lsmkv.iterator.MergingIterator;
import io.github.surya_8143.lsmkv.iterator.RangeIterator;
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
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The LSM-tree key-value store.
 *
 * <p><strong>Writes</strong> go to the write-ahead log and then the memtable. When the memtable
 * outgrows {@code memtableSize}, the commit leader <em>rotates</em>: it starts a new log, freezes the
 * memtable as the immutable memtable and wakes the background thread ({@code lsmkv-bg}), which
 * writes it out as a level-0 table, records the table and the new log number in the MANIFEST, and
 * deletes logs that are no longer needed. Writers carry on into the new memtable meanwhile; only if
 * it fills up before the flush finishes does the leader wait (a <em>write stall</em>).
 *
 * <p>Reads pin the current {@link SuperVersion} (memtable, immutable memtable, table version) and look
 * newest to oldest: memtable, immutable memtable, level-0 tables newest first, then at most one table
 * per deeper level, skipping tables whose key range excludes the key. The first answer wins, and a
 * tombstone means "not found". Scans merge every source with a {@link MergingIterator}. Because the
 * pinned super version holds references on its tables, a table replaced in the meantime stays open
 * until the read finishes.
 *
 * <p><strong>Concurrency.</strong> Writes go through a {@link WriteQueue} (group commit), so the log
 * and the memtable have one writer at a time. Readers take no lock on the memtable: the skip list is
 * safe for one writer and any number of concurrent readers (see
 * {@link io.github.surya_8143.lsmkv.memtable.SkipList}). They only take
 * {@code svLock}, briefly, to pin the super version. The store {@code mutex} guards the hand-over
 * between the leader and the background thread (the immutable memtable, shutdown); neither readers
 * nor the log path take it. Lock order: write queue, then the log lock (only to record a failure),
 * then {@code mutex}, then {@code svLock}.
 *
 * <p><strong>Errors.</strong> The first failure to write the log, a table or the MANIFEST, in the
 * foreground or the background, is kept as {@code bgError}: later writes fail fast, reads keep
 * working, {@code close()} still succeeds, and recovery picks up from the last durable state.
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
    /** The active memtable. Replaced only by the writer (commit leader or exclusive action) with {@code mutex} held. */
    private MemTable mem = new MemTable();
    private final Object svLock = new Object();
    private SuperVersion superVersion;
    private final ReentrantLock walLock = new ReentrantLock();
    private LogWriter log;
    private final WriteQueue writeQueue;
    /**
     * Stops the periodic syncer. Not {@code interrupt()}: an interrupt that reaches the syncer inside
     * {@code FileChannel.force} closes the log's channel (PeriodicSyncCloseTest).
     */
    private final CountDownLatch stopPeriodicSync = new CountDownLatch(1);
    private final Thread periodicSyncer;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<IOException> bgError = new AtomicReference<>();

    // Hand-over between the commit leader and the background thread.
    private final ReentrantLock mutex = new ReentrantLock();
    /** Signalled when there is background work, and at shutdown. */
    private final Condition bgWork = mutex.newCondition();
    /** Signalled after every background step and when a failure is recorded. */
    private final Condition bgDone = mutex.newCondition();
    /** The memtable being flushed, or {@code null}; guarded by {@code mutex}. */
    private MemTable imm;
    /** The first log whose writes are not in {@code imm}: the flush's new log number. */
    private long immLogNumber;
    /** Whether the background thread is in the middle of a step; guarded by {@code mutex}. */
    private boolean bgBusy;
    /** Tells the background thread to exit; guarded by {@code mutex}. */
    private boolean shuttingDown;
    /** A manual compaction of everything was requested and hasn't finished; guarded by {@code mutex}. */
    private boolean manualCompaction;
    /** Whether the last manual compaction ran to completion; guarded by {@code mutex}. */
    private boolean manualCompactionDone;
    /** Set at close: no new compactions, and a running one is abandoned. */
    private volatile boolean stopCompactions;
    private final CompactionPicker picker;
    private final CompactionJob compactionJob;
    private final Thread bgThread;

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
        this.picker = new CompactionPicker(options);
        this.compactionJob = new CompactionJob(env, dir, options, versions, stats, () -> stopCompactions);
        this.bgThread = Thread.ofPlatform().daemon().name("lsmkv-bg").start(this::backgroundLoop);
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
        long[] counts = validate(batch);
        ensureOpen();
        throwIfFailed();
        writeQueue.write(batch, writeOptions.sync() || options.syncPolicy().syncsEveryWrite());
        for (long i = 0; i < counts[0]; i++) {
            stats.recordPut();
        }
        for (long i = 0; i < counts[1]; i++) {
            stats.recordDelete();
        }
        stats.recordUserBytes(counts[2]);
        stats.recordWriteBatch();
    }

    /**
     * Validates every operation before anything is written; returns {puts, deletes, user bytes}
     * (keys and values of puts, keys of deletes).
     */
    private long[] validate(WriteBatch batch) {
        if (batch.approximateSize() > FramedRecord.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("write batch is %d bytes; the limit is %d"
                    .formatted(batch.approximateSize(), FramedRecord.MAX_PAYLOAD_BYTES));
        }
        long[] counts = new long[3];
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                validateKey(key);
                validateValue(value);
                counts[0]++;
                counts[2] += key.length + value.length;
            }

            @Override
            public void delete(byte[] key) {
                validateKey(key);
                counts[1]++;
                counts[2] += key.length;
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
            Value value = sv.mem().get(key);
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
     * <p>Scans are <em>weakly consistent</em>. The iterator pins the current super version, so the
     * immutable memtable and the tables it reads stay as they were, open and on disk, until it is
     * closed, even if a flush or compaction replaces them; it reads them lazily. The active memtable
     * is read live, without a lock or a copy. So every write that finished before this call is seen,
     * keys come in order and at most once, and a key written during the scan shows either what it had
     * when the scan started (possibly nothing) or a newer value. Snapshot isolation would need
     * sequence numbers (future work). Close iterators before closing the store: an open one keeps its
     * tables open.
     */
    @Override
    public KvIterator scan(byte[] startInclusive, byte[] endExclusive) throws IOException {
        ensureOpen();
        SuperVersion sv = acquireSuperVersion();
        try {
            List<InternalIterator> sources = new ArrayList<>();
            sources.add(sv.mem().iterator());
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
     * store's reference to the old one. Called with {@code mutex} held by the thread that changed
     * {@code mem}, {@code imm} or the version, so two installs can't interleave and lose a change.
     */
    private void installSuperVersion() {
        assert mutex.isHeldByCurrentThread();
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

    /** One level of the table layout: how many tables it holds and their total size in bytes. */
    public record LevelSummary(int level, int files, long bytes) {}

    /** Returns every level's table count and size, level 0 first, from the current version. Cheap. */
    public List<LevelSummary> levels() {
        ensureOpen();
        Version version = versions.acquireCurrent();
        try {
            List<LevelSummary> levels = new ArrayList<>(version.numLevels());
            for (int level = 0; level < version.numLevels(); level++) {
                levels.add(new LevelSummary(level, version.files(level).size(), version.levelBytes(level)));
            }
            return levels;
        } finally {
            version.unref();
        }
    }

    /**
     * Measures the tables' space amplification with a full merge of the current version (see
     * {@link SpaceUsage}). Writes still in a memtable are not counted; flush first for a complete
     * figure. Costs a read of every table, bypassing the block cache.
     */
    public SpaceUsage spaceUsage() throws IOException {
        ensureOpen();
        Version version = versions.acquireCurrent();
        try {
            return SpaceUsage.measure(version);
        } finally {
            version.unref();
        }
    }

    /**
     * Flushes the memtable to a level-0 table now, if it holds anything, and waits until the flush
     * is installed. Writes wait meanwhile. For tests.
     */
    public void flushForTesting() throws IOException {
        ensureOpen();
        writeQueue.exclusive(() -> {
            mutex.lock();
            try {
                awaitNoImmutable();
                if (!mem.isEmpty()) {
                    rotate();
                    awaitNoImmutable();
                }
            } finally {
                mutex.unlock();
            }
        });
    }

    /**
     * Flushes the memtable, then compacts every level into the next, top to bottom, so that all data
     * ends up merged in the last level with every tombstone dropped. Writes wait meanwhile. The work
     * runs on the background thread, like any compaction. For tests.
     *
     * @throws IOException if a flush or compaction fails, or the store starts closing meanwhile
     */
    public void compactAllForTesting() throws IOException {
        ensureOpen();
        writeQueue.exclusive(() -> {
            mutex.lock();
            try {
                awaitNoImmutable();
                if (!mem.isEmpty()) {
                    rotate();
                    awaitNoImmutable();
                }
                manualCompaction = true;
                manualCompactionDone = false;
                bgWork.signal();
                while (manualCompaction && !stopCompactions) {
                    throwIfFailed();
                    bgDone.awaitUninterruptibly();
                }
                throwIfFailed();
                if (!manualCompactionDone) {
                    manualCompaction = false;
                    throw new IOException("compaction abandoned: the store is closing");
                }
            } finally {
                mutex.unlock();
            }
        });
    }

    /** Waits until the background thread has nothing left to do (or has failed). For tests. */
    public void awaitBackgroundIdleForTesting() {
        mutex.lock();
        try {
            while ((bgBusy || hasBackgroundWork()) && bgError.get() == null) {
                bgDone.awaitUninterruptibly();
            }
        } finally {
            mutex.unlock();
        }
    }

    /** Returns where the next compaction of {@code level} starts, or {@code null}. For tests. */
    public byte[] compactPointerForTesting(int level) {
        return versions.compactPointer(level);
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
     * Waits for queued writes, syncs and closes the log, lets the background thread finish the flush
     * in progress and stops it, flushes the memtable so the next open has nothing to replay, and
     * releases the directory lock. After a failure the sync and the flush are skipped: recovery will
     * replay whatever reached the log. Close scan iterators first; an open one keeps its tables open.
     */
    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // A running compaction is abandoned (it resumes after the next open); flushes still finish.
        // Wake anyone waiting for a compaction (a writer stalled on level 0, compactAllForTesting).
        stopCompactions = true;
        mutex.lock();
        try {
            bgDone.signalAll();
        } finally {
            mutex.unlock();
        }
        if (periodicSyncer != null) {
            stopPeriodicSync.countDown();
            joinUninterruptibly(periodicSyncer);
        }
        IOException failure = null;
        try {
            writeQueue.close(() -> {
                walLock.lock();
                try {
                    if (bgError.get() == null) {
                        log.sync();
                        stats.recordWalSync();
                    }
                    log.close();
                } finally {
                    walLock.unlock();
                }
                stopBackgroundWork(true);
                if (bgError.get() == null && !mem.isEmpty()) {
                    long logNumberAfter = versions.newFileNumber();
                    MemTable table;
                    mutex.lock();
                    try {
                        table = freezeMemtable(logNumberAfter);
                    } finally {
                        mutex.unlock();
                    }
                    // No new log: every log below this fresh number is now obsolete.
                    flushImmutable(table, logNumberAfter);
                }
            });
        } catch (IOException e) {
            failure = e;
        }
        stopBackgroundWork(false);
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

        /**
         * Makes sure the memtable has room, the LevelDB way ({@code DBImpl::MakeRoomForWrite}):
         * <ol>
         *   <li>once level 0 reaches {@code l0SlowdownTrigger} files, delay this write by 1 ms (once
         *       per write), handing the CPU to compaction and spreading the delay over many writes
         *       instead of one long stop;</li>
         *   <li>if the memtable has room, go ahead;</li>
         *   <li>if the previous memtable is still being flushed, wait for it;</li>
         *   <li>if level 0 has reached {@code l0StopTrigger} files, wait for compaction;</li>
         *   <li>otherwise rotate.</li>
         * </ol>
         * Called by the leader, which stays at the head of the write queue meanwhile. While the store
         * is closing, compactions stop, so the level-0 stop no longer applies.
         */
        @Override
        public void makeRoomForWrite() throws IOException {
            boolean allowDelay = true;
            mutex.lock();
            try {
                while (true) {
                    throwIfFailed();
                    int level0 = versions.current().files(0).size();
                    if (allowDelay && level0 >= options.l0SlowdownTrigger()) {
                        allowDelay = false;
                        long start = System.nanoTime();
                        mutex.unlock();
                        try {
                            Thread.sleep(1);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            mutex.lock();
                        }
                        stats.recordSlowdownStall(System.nanoTime() - start);
                    } else if (mem.approximateBytes() < options.memtableSize()) {
                        return;
                    } else if (imm != null) {
                        long start = System.nanoTime();
                        bgDone.awaitUninterruptibly();
                        stats.recordMemtableStall(System.nanoTime() - start);
                    } else if (level0 >= options.l0StopTrigger() && !stopCompactions) {
                        long start = System.nanoTime();
                        bgDone.awaitUninterruptibly();
                        stats.recordLevel0Stall(System.nanoTime() - start);
                    } else {
                        rotate();
                        return;
                    }
                }
            } finally {
                mutex.unlock();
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
                recordFailure(e);
                throw e;
            } finally {
                walLock.unlock();
            }

            // Readers may be in the memtable meanwhile; the skip list allows one writer alongside them.
            applyTo(mem, group);
        }
    }

    /**
     * Starts a new log, freezes the memtable as the immutable memtable and wakes the background
     * thread to flush it. Called with {@code mutex} held and no immutable memtable, by the commit
     * leader or an exclusive action, so no commit overlaps it. Releases {@code mutex} during the I/O;
     * nothing else can create an immutable memtable meanwhile.
     */
    private void rotate() throws IOException {
        assert mutex.isHeldByCurrentThread() && imm == null;
        long newLogNumber;
        mutex.unlock();
        try {
            newLogNumber = versions.newFileNumber();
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
        } catch (IOException e) {
            recordFailure(e);
            throw e;
        } finally {
            mutex.lock();
        }
        freezeMemtable(newLogNumber);
        bgWork.signal();
    }

    /**
     * Makes the active memtable the immutable one, recording {@code logNumberAfter} for its flush,
     * and installs a super version with a fresh memtable. Called with {@code mutex} held.
     */
    private MemTable freezeMemtable(long logNumberAfter) {
        imm = mem;
        mem = new MemTable();
        immLogNumber = logNumberAfter;
        installSuperVersion();
        return imm;
    }

    /** Waits, with {@code mutex} held, until no flush is pending; throws if background work failed. */
    private void awaitNoImmutable() throws IOException {
        while (imm != null) {
            throwIfFailed();
            bgDone.awaitUninterruptibly();
        }
        throwIfFailed();
    }

    /**
     * The background thread. Each step does one thing, in priority order: flush the immutable memtable
     * (writers may be waiting for it), run a requested manual compaction, or run the compaction the
     * picker chooses. After each step it signals {@code bgDone} and re-evaluates, so a flush that makes
     * level 0 due is followed by a compaction. After a failure it does nothing more until shutdown.
     * Trade-off (as in LevelDB): a long compaction delays the next flush.
     */
    private void backgroundLoop() {
        mutex.lock();
        try {
            while (true) {
                while (!shuttingDown && !hasBackgroundWork()) {
                    bgWork.awaitUninterruptibly();
                }
                if (shuttingDown) {
                    return;
                }
                MemTable table = imm;
                long logNumberAfter = immLogNumber;
                boolean manual = table == null && manualCompaction;
                boolean succeeded = false;
                bgBusy = true;
                mutex.unlock();
                try {
                    if (table != null) {
                        flushImmutable(table, logNumberAfter);
                    } else if (manual) {
                        compactEverything();
                    } else {
                        compactOnce();
                    }
                    succeeded = true;
                } catch (CancellationException e) {
                    LOG.log(Level.DEBUG, "compaction abandoned: the store is closing");
                } catch (Throwable t) {
                    String what = table != null ? "flush" : "compaction";
                    recordFailure(t instanceof IOException io ? io : new IOException("background " + what + " failed: " + t, t));
                    LOG.log(Level.ERROR, "background " + what + " failed; writes are disabled until the store is reopened", t);
                    if (t instanceof Error error) {
                        throw error;
                    }
                } finally {
                    mutex.lock();
                    if (manual) {
                        manualCompaction = false;
                        manualCompactionDone = succeeded;
                    }
                    bgBusy = false;
                    bgDone.signalAll();
                }
            }
        } finally {
            bgDone.signalAll();
            mutex.unlock();
        }
    }

    /** Returns whether the background thread has something to do. Called with {@code mutex} held. */
    private boolean hasBackgroundWork() {
        if (bgError.get() != null) {
            return false;
        }
        if (imm != null) {
            return true;
        }
        if (stopCompactions) {
            return false;
        }
        return manualCompaction || picker.needsCompaction(versions.current());
    }

    /** Runs the compaction the picker chooses, if any, and installs the result. */
    private void compactOnce() throws IOException {
        Version version = versions.acquireCurrent();
        try {
            Compaction c = picker.pick(version, versions::compactPointer);
            if (c == null) {
                return;
            }
            compactionJob.run(c);
        } finally {
            version.unref();
        }
        installAfterCompaction();
    }

    /**
     * Compacts every level into the next, top to bottom, so all data ends up merged in the last level
     * with every droppable tombstone dropped. For tests ({@link #compactAllForTesting()}).
     */
    private void compactEverything() throws IOException {
        for (int level = 0; level < versions.numLevels() - 1; level++) {
            Version version = versions.acquireCurrent();
            try {
                Compaction c = picker.pickWholeLevel(version, level);
                if (c == null) {
                    continue;
                }
                compactionJob.run(c);
            } finally {
                version.unref();
            }
            installAfterCompaction();
        }
    }

    private void installAfterCompaction() {
        mutex.lock();
        try {
            installSuperVersion();
        } finally {
            mutex.unlock();
        }
    }

    /**
     * Stops the background thread and waits for it to exit. With {@code drain}, first waits until the
     * pending flush, if any, is done (or has failed). Idempotent.
     */
    private void stopBackgroundWork(boolean drain) {
        mutex.lock();
        try {
            if (drain) {
                while (imm != null && bgError.get() == null && !shuttingDown) {
                    bgDone.awaitUninterruptibly();
                }
            }
            shuttingDown = true;
            bgWork.signalAll();
        } finally {
            mutex.unlock();
        }
        joinUninterruptibly(bgThread);
    }

    /**
     * Writes {@code table} as a level-0 table and installs it with {@code logNumberAfter}, the first
     * log whose contents are not in any table. The order is what makes a crash at any point safe:
     * table written and synced, then the MANIFEST that refers to it, then the old logs deleted. Runs
     * on the background thread, or at close once that thread has stopped.
     */
    private void flushImmutable(MemTable table, long logNumberAfter) throws IOException {
        FileMeta meta = writeLevel0Table(env, dir, options, versions.newFileNumber(), table);
        CrashPoints.hit("flush.after-table-write");
        versions.logAndApply(new VersionEdit().addFile(0, meta).setLogNumber(logNumberAfter));
        CrashPoints.hit("flush.after-manifest");
        mutex.lock();
        try {
            imm = null;
            installSuperVersion();
        } finally {
            mutex.unlock();
        }
        stats.recordFlush(meta.size());
        deleteObsoleteFiles(env, dir, versions, false);
    }

    /**
     * Deletes logs older than the MANIFEST's log number (their contents are in tables). With
     * {@code orphanTables}, which only recovery may use, also deletes tables the MANIFEST doesn't list:
     * left by a crash between writing a table and recording it. At runtime such a table may be a flush
     * or compaction output about to be recorded, and replaced tables are deleted by their handles once
     * no reader holds them. A file that can't be deleted is only logged (as LevelDB does): it is
     * garbage, not state, and the next sweep retries.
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
            boolean obsolete = n.type() == FileType.LOG && n.number() < oldestNeededLog
                    || orphanTables && n.type() == FileType.TABLE && !live.contains(n.number());
            if (obsolete) {
                try {
                    env.delete(path);
                } catch (IOException e) {
                    LOG.log(Level.WARNING, "could not delete obsolete file " + path.getFileName(), e);
                }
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
            recordFailure(e);
            throw e;
        } finally {
            walLock.unlock();
        }
    }

    /**
     * Keeps the first failure as {@code bgError}, after which writes fail fast, and wakes anyone
     * waiting for background work so they see it.
     */
    private void recordFailure(IOException e) {
        if (bgError.compareAndSet(null, e)) {
            stats.recordBackgroundError(e);
        }
        mutex.lock();
        try {
            bgDone.signalAll();
        } finally {
            mutex.unlock();
        }
    }

    private static void joinUninterruptibly(Thread thread) {
        boolean interrupted = false;
        while (true) {
            try {
                thread.join();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private Thread startPeriodicSync(Duration interval) {
        return Thread.ofPlatform().daemon().name("lsmkv-wal-sync").start(() -> {
            while (!closed.get()) {
                try {
                    if (stopPeriodicSync.await(interval.toNanos(), TimeUnit.NANOSECONDS)) {
                        return;
                    }
                } catch (InterruptedException e) {
                    return;
                }
                if (closed.get() || bgError.get() != null) {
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
        IOException failure = bgError.get();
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
