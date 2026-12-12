package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.iterator.LevelIterator;
import io.github.surya_8143.lsmkv.iterator.MergingIterator;
import io.github.surya_8143.lsmkv.iterator.RangeIterator;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.Version;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * How much disk a store's tables take compared with the data they hold.
 *
 * <p><em>Space amplification</em> = table bytes / live bytes. Live data is what a full scan of the
 * tables returns: the newest value of each key, without tombstones. Everything else in the files is
 * overhead the next compactions can reclaim: older copies of overwritten keys, deleted values and
 * the tombstones themselves, plus the fixed costs of blocks, index and Bloom filter (offset in part
 * by prefix compression). Leveled compaction keeps it close to 1.1 in steady state, because the last
 * level holds about 90% of the data and the levels above can shadow only that much.
 *
 * <p>Only tables are measured: writes still in a memtable (and its log) are not counted on either
 * side.
 *
 * @param tableBytes the size of every table file in the version
 * @param liveKeys keys a full scan of the tables returns
 * @param liveBytes the key and value bytes of those entries
 */
public record SpaceUsage(long tableBytes, long liveKeys, long liveBytes) {

    /** Table bytes per live byte, or {@code NaN} if the tables hold no live data. */
    public double amplification() {
        return liveBytes == 0 ? Double.NaN : (double) tableBytes / liveBytes;
    }

    /**
     * Measures {@code version} by merging all its tables, newest first, as a scan would. Reads bypass
     * the block cache, like a compaction's, so measuring doesn't evict the working set.
     */
    public static SpaceUsage measure(Version version) throws IOException {
        long tableBytes = 0;
        List<InternalIterator> sources = new ArrayList<>();
        try {
            for (int level = 0; level < version.numLevels(); level++) {
                tableBytes += version.levelBytes(level);
                List<TableHandle> tables = version.handles(level);
                if (level == 0) {
                    for (TableHandle table : tables) {
                        sources.add(table.reader().compactionIterator());
                    }
                } else if (!tables.isEmpty()) {
                    sources.add(new LevelIterator(tables, true));
                }
            }
        } catch (RuntimeException e) {
            sources.forEach(InternalIterator::close);
            throw e;
        }
        long liveKeys = 0;
        long liveBytes = 0;
        try (KvIterator all = new RangeIterator(new MergingIterator(sources), null, null)) {
            while (all.hasNext()) {
                KvEntry entry = all.next();
                liveKeys++;
                liveBytes += entry.key().length + entry.value().length;
            }
        }
        return new SpaceUsage(tableBytes, liveKeys, liveBytes);
    }
}
