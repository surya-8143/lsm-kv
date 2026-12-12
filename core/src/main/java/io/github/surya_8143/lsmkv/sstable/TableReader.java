package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.bloom.BloomFilter;
import io.github.surya_8143.lsmkv.cache.BlockKey;
import io.github.surya_8143.lsmkv.cache.ShardedLruCache;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.RandomReadFile;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;

/**
 * Reads an SSTable written by {@link TableBuilder}.
 *
 * <p>{@link #open} reads only the footer, the Bloom filter and the index; data blocks are read on
 * demand. A point lookup asks the filter first; if the key may be present, it binary-searches the
 * in-memory index for the one block that may hold the key, reads it with a single positional read,
 * verifies its checksum and searches it. Immutable after opening and safe to share between threads.
 */
public final class TableReader implements Closeable {

    private final Path path;
    private final long number;
    private final RandomReadFile file;
    private final Footer footer;
    private final IndexBlock index;
    private final BloomFilter filter;
    private final Stats stats;
    private final ShardedLruCache<BlockKey, Block> cache;

    private TableReader(Path path, long number, RandomReadFile file, Footer footer, IndexBlock index,
                        BloomFilter filter, Stats stats, ShardedLruCache<BlockKey, Block> cache) {
        this.path = path;
        this.number = number;
        this.file = file;
        this.footer = footer;
        this.index = index;
        this.filter = filter;
        this.stats = stats;
        this.cache = cache;
    }

    /** Opens a table for inspection, uncached and with throwaway statistics. */
    public static TableReader open(Env env, Path path, long number) throws IOException {
        return open(env, path, number, new Stats(), null);
    }

    /**
     * Opens table number {@code number} at {@code path}, verifying the footer, the Bloom filter and
     * the index. Reads and filter results are recorded in {@code stats}; data blocks are shared
     * through {@code cache}, or read every time if it is {@code null}.
     *
     * @throws CorruptionException if the file is not a valid table
     */
    public static TableReader open(Env env, Path path, long number, Stats stats,
                                   ShardedLruCache<BlockKey, Block> cache) throws IOException {
        RandomReadFile file = env.openRandomRead(path);
        try {
            long size = file.size();
            if (size < Footer.SIZE) {
                throw new CorruptionException("%s is %d bytes, too short to be a table".formatted(path.getFileName(), size));
            }
            Footer footer = Footer.decode(read(file, size - Footer.SIZE, Footer.SIZE));
            long dataEnd = footer.bloomOffset();
            if (footer.bloomOffset() + footer.bloomLength() != footer.indexOffset()
                    || footer.indexOffset() + footer.indexLength() != size - Footer.SIZE) {
                throw new CorruptionException("%s: footer offsets don't match the file size".formatted(path.getFileName()));
            }
            BloomFilter filter = footer.bloomLength() == 0 ? null
                    : BloomFilter.decode(read(file, footer.bloomOffset(), footer.bloomLength()));
            IndexBlock index = IndexBlock.decode(read(file, footer.indexOffset(), footer.indexLength()));
            long expected = 0;
            for (int i = 0; i < index.count(); i++) {
                if (index.offset(i) != expected || index.size(i) <= 0) {
                    throw new CorruptionException("%s: index entry %d points outside the data".formatted(path.getFileName(), i));
                }
                expected += index.size(i);
            }
            if (expected != dataEnd) {
                throw new CorruptionException("%s: data blocks end at %d but the footer says %d"
                        .formatted(path.getFileName(), expected, dataEnd));
            }
            return new TableReader(path, number, file, footer, index, filter, stats, cache);
        } catch (IOException | RuntimeException e) {
            file.close();
            throw e;
        }
    }

    /**
     * Returns the value or tombstone stored for {@code key}, or {@code null} if this table doesn't
     * contain it. Checks the Bloom filter first, so most absent keys cost no block read.
     */
    public Value get(byte[] key) throws IOException {
        if (filter != null) {
            stats.recordBloomCheck();
            if (!filter.mightContain(key)) {
                stats.recordBloomNegative();
                return null;
            }
        }
        Value result = null;
        int block = index.find(key);
        if (block < index.count()) {
            BlockIterator it = readBlock(block, true).iterator();
            it.seek(key);
            if (it.isValid() && Bytes.compare(it.key(), key) == 0) {
                result = it.value();
            }
        }
        if (filter != null && result == null) {
            stats.recordBloomFalsePositive();
        }
        return result;
    }

    /** Returns an unpositioned cursor over every entry, tombstones included. */
    public TableIterator iterator() {
        return new TableIterator(this, true);
    }

    /**
     * Returns a cursor for a compaction: it reads every block straight from disk, without looking in
     * the block cache or filling it, so that a compaction streaming through many tables doesn't evict
     * the blocks that reads are using (LevelDB's {@code fill_cache = false}). Its reads aren't counted
     * in {@link Stats#blockReads()}; compactions have their own byte counters.
     */
    public TableIterator compactionIterator() {
        return new TableIterator(this, false);
    }

    /**
     * Returns data block {@code i}: with {@code useCache}, from the cache if present, otherwise read
     * from disk, verified, and cached. Concurrent misses on the same block may both read it; the second
     * put just replaces the first, so the only cost is a duplicate read.
     */
    Block readBlock(int i, boolean useCache) throws IOException {
        if (!useCache) {
            return readFromDisk(i);
        }
        BlockKey key = null;
        if (cache != null) {
            key = new BlockKey(number, index.offset(i));
            Block cached = cache.get(key);
            if (cached != null) {
                stats.recordCacheHit();
                return cached;
            }
            stats.recordCacheMiss();
        }
        stats.recordBlockRead();
        Block block = readFromDisk(i);
        if (cache != null) {
            cache.put(key, block);
        }
        return block;
    }

    private Block readFromDisk(int i) throws IOException {
        try {
            return new Block(read(file, index.offset(i), index.size(i)));
        } catch (CorruptionException e) {
            throw new CorruptionException("%s, block %d at offset %d: %s"
                    .formatted(path.getFileName(), i, index.offset(i), e.getMessage()), e);
        }
    }

    /** Returns the table's file number. */
    public long number() {
        return number;
    }

    /** Returns the number of entries recorded in the footer. */
    public long entries() {
        return footer.entries();
    }

    /** Returns the number of data blocks. */
    public int blockCount() {
        return index.count();
    }

    /** Returns whether the table has a Bloom filter. */
    public boolean hasFilter() {
        return filter != null;
    }

    /** Returns the Bloom filter, or {@code null}, for inspection tools. */
    public BloomFilter filter() {
        return filter;
    }

    /** Returns the footer, for inspection tools. */
    public Footer footer() {
        return footer;
    }

    /** Returns the index, for inspection tools and iterators. */
    public IndexBlock index() {
        return index;
    }

    @Override
    public void close() throws IOException {
        file.close();
    }

    private static byte[] read(RandomReadFile file, long position, int length) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(length);
        file.read(position, buf);
        return buf.array();
    }
}
