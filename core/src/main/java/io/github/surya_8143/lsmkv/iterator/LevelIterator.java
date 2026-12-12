package io.github.surya_8143.lsmkv.iterator;

import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.TableHandle;
import java.io.IOException;
import java.util.List;

/**
 * A cursor over one sorted run of tables, such as a level 1+ of the tree: the tables are sorted by key
 * and don't overlap, so the run behaves like one big table. Only the table under the cursor is open
 * for iteration; the next one is opened when the cursor walks off the end of the current one, and a
 * seek binary-searches for the one table that can hold the target.
 *
 * <p>So a scan or compaction over a level costs one cursor in the merge, not one per table: with
 * hundreds of tables in a deep level, that keeps the merge heap (or loser tree) small.
 */
public final class LevelIterator implements InternalIterator {

    private final List<TableHandle> tables;
    private final boolean forCompaction;
    private int index;
    private InternalIterator current;

    /**
     * Creates an unpositioned cursor over {@code tables}, which must be sorted by key and must not
     * overlap. The caller keeps the tables referenced (open) while the cursor is in use.
     */
    public LevelIterator(List<TableHandle> tables) {
        this(tables, false);
    }

    /**
     * Creates a cursor as above; with {@code forCompaction}, the tables are read with
     * {@link io.github.surya_8143.lsmkv.sstable.TableReader#compactionIterator()}, bypassing the block cache.
     */
    public LevelIterator(List<TableHandle> tables, boolean forCompaction) {
        this.tables = List.copyOf(tables);
        this.forCompaction = forCompaction;
        this.index = this.tables.size();
    }

    @Override
    public boolean isValid() {
        return current != null && current.isValid();
    }

    @Override
    public void seekToFirst() throws IOException {
        open(0);
        if (current != null) {
            current.seekToFirst();
        }
        skipEmptyTables();
    }

    @Override
    public void seek(byte[] target) throws IOException {
        int lo = 0;
        int hi = tables.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (Bytes.compare(tables.get(mid).meta().largest(), target) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        open(lo);
        if (current != null) {
            current.seek(target);
        }
        skipEmptyTables();
    }

    @Override
    public void next() throws IOException {
        checkValid();
        current.next();
        skipEmptyTables();
    }

    @Override
    public byte[] key() {
        checkValid();
        return current.key();
    }

    @Override
    public Value value() {
        checkValid();
        return current.value();
    }

    @Override
    public void close() {
        if (current != null) {
            current.close();
            current = null;
        }
        index = tables.size();
    }

    /** Returns the index of the table under the cursor. For tests. */
    int tableIndexForTesting() {
        return index;
    }

    /** Moves on to the next table while the current one is exhausted. */
    private void skipEmptyTables() throws IOException {
        while (current != null && !current.isValid()) {
            open(index + 1);
            if (current != null) {
                current.seekToFirst();
            }
        }
    }

    private void open(int i) {
        if (current != null) {
            current.close();
            current = null;
        }
        index = i;
        if (i < tables.size()) {
            current = forCompaction ? tables.get(i).reader().compactionIterator() : tables.get(i).reader().iterator();
        }
    }

    private void checkValid() {
        if (!isValid()) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
    }
}
