package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.cache.BlockKey;
import io.github.surya_8143.lsmkv.cache.ShardedLruCache;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.sstable.Block;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.sstable.TableReader;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Keeps one open {@link TableReader} per live table, so a lookup doesn't reopen the file and re-read
 * its footer and index every time. Readers are opened on first use (and eagerly at store open, which
 * verifies every table) and closed when their table is deleted or the store closes. Thread-safe.
 */
public final class TableCache implements Closeable {

    private final Env env;
    private final Path dir;
    private final Stats stats;
    private final ShardedLruCache<BlockKey, Block> blockCache;
    private final Map<Long, TableReader> readers = new HashMap<>();

    /**
     * Creates a cache for the tables in {@code dir} whose readers record into {@code stats} and share
     * {@code blockCache} ({@code null} for no block cache).
     */
    public TableCache(Env env, Path dir, Stats stats, ShardedLruCache<BlockKey, Block> blockCache) {
        this.env = env;
        this.dir = dir;
        this.stats = stats;
        this.blockCache = blockCache;
    }

    /** Returns the reader for table {@code number}, opening (and verifying) it if needed. */
    public synchronized TableReader get(long number) throws IOException {
        TableReader reader = readers.get(number);
        if (reader == null) {
            reader = TableReader.open(env, FileNames.tableFile(dir, number), number, stats, blockCache);
            readers.put(number, reader);
        }
        return reader;
    }

    /** Closes and forgets table {@code number}'s reader, before its file is deleted. */
    public synchronized void evict(long number) throws IOException {
        TableReader reader = readers.remove(number);
        if (reader != null) {
            reader.close();
        }
    }

    /** Returns the number of open readers. */
    public synchronized int size() {
        return readers.size();
    }

    @Override
    public synchronized void close() throws IOException {
        List<TableReader> all = new ArrayList<>(readers.values());
        readers.clear();
        IOException failure = null;
        for (TableReader reader : all) {
            try {
                reader.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
