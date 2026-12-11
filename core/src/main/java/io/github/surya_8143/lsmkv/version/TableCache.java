package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.cache.BlockKey;
import io.github.surya_8143.lsmkv.cache.ShardedLruCache;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.sstable.Block;
import io.github.surya_8143.lsmkv.sstable.TableReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Opens tables as {@link TableHandle}s that share the store's statistics and block cache, and counts
 * how many are open. Each table is opened once, when it enters the store (at recovery, or when a
 * flush or compaction installs it), and stays open until its last version lets go. Thread-safe.
 */
public final class TableCache implements Version.Opener {

    private final Env env;
    private final Path dir;
    private final Stats stats;
    private final ShardedLruCache<BlockKey, Block> blockCache;
    private final AtomicInteger openHandles = new AtomicInteger();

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

    /** Opens and verifies the table {@code meta} describes. */
    @Override
    public TableHandle open(FileMeta meta) throws IOException {
        Path path = FileNames.tableFile(dir, meta.number());
        TableReader reader = TableReader.open(env, path, meta.number(), stats, blockCache);
        openHandles.incrementAndGet();
        return new TableHandle(meta, reader, path, env, openHandles::decrementAndGet);
    }

    /** Returns the number of handles not yet closed. Zero after a clean shutdown. */
    public int openHandles() {
        return openHandles.get();
    }
}
