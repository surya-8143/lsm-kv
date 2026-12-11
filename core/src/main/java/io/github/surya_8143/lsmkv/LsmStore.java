package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.iterator.RangeIterator;
import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.memtable.Value;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * The LSM-tree key-value store.
 *
 * <p><strong>Phase 1 (v0): in memory only.</strong> All data lives in one {@link MemTable} and is
 * lost on close; {@code dir} is recorded but not touched. Every operation synchronizes on the store,
 * so the single-writer skip list is never read while it is being modified. A scan copies its whole
 * range while holding the lock and then iterates the copy. Later phases add the write-ahead log,
 * on-disk tables, background compaction and finer-grained concurrency.
 */
public final class LsmStore implements KvStore {

    private static final System.Logger LOG = System.getLogger(LsmStore.class.getName());

    private final Path dir;
    private final Options options;
    private final Stats stats = new Stats();

    private MemTable mem = new MemTable();
    private boolean closed;

    private LsmStore(Path dir, Options options) {
        this.dir = dir;
        this.options = options;
    }

    /**
     * Opens the store in {@code dir}.
     *
     * @throws IOException if the store can't be opened
     */
    public static LsmStore open(Path dir, Options options) throws IOException {
        Objects.requireNonNull(dir, "dir");
        Objects.requireNonNull(options, "options");
        LsmStore store = new LsmStore(dir, options);
        LOG.log(Level.DEBUG, "opened in-memory store for {0}", dir);
        return store;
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
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                validateKey(key);
                validateValue(value);
            }

            @Override
            public void delete(byte[] key) {
                validateKey(key);
            }
        });
        synchronized (this) {
            ensureOpen();
            MemTable target = mem;
            batch.forEach(new WriteBatch.Handler() {
                @Override
                public void put(byte[] key, byte[] value) {
                    target.put(key, value);
                    stats.recordPut();
                }

                @Override
                public void delete(byte[] key) {
                    target.delete(key);
                    stats.recordDelete();
                }
            });
            stats.recordWriteBatch();
        }
    }

    @Override
    public byte[] get(byte[] key) throws IOException {
        validateKey(key);
        Value value;
        synchronized (this) {
            ensureOpen();
            value = mem.get(key);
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
        List<KvEntry> entries = new ArrayList<>();
        synchronized (this) {
            ensureOpen();
            try (RangeIterator range = new RangeIterator(mem.iterator(), startInclusive, endExclusive)) {
                range.forEachRemaining(entries::add);
            }
        }
        stats.recordScan();
        return new SnapshotIterator(entries);
    }

    /** No-op in v0: there is no log yet. */
    @Override
    public synchronized void syncWal() throws IOException {
        ensureOpen();
    }

    @Override
    public Stats stats() {
        return stats;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        mem = null;
        LOG.log(Level.DEBUG, "closed store for {0}", dir);
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("store is closed");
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

    /** Iterates entries a scan copied out of the store while holding the lock. */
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
