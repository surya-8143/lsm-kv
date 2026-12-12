package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.memtable.Value;
import java.io.IOException;

/**
 * A two-level cursor over a whole table: the index picks a data block, a {@link BlockIterator} walks
 * it, and running off the end of one block loads the next. Blocks are read lazily, so a short scan
 * touches only the blocks it needs. Not thread-safe.
 */
public final class TableIterator implements InternalIterator {

    private final TableReader table;
    private final boolean useCache;
    private int blockIndex;
    private BlockIterator block;

    TableIterator(TableReader table, boolean useCache) {
        this.table = table;
        this.useCache = useCache;
    }

    @Override
    public boolean isValid() {
        return block != null && block.isValid();
    }

    @Override
    public void seekToFirst() throws IOException {
        if (!loadBlock(0)) {
            return;
        }
        block.seekToFirst();
        skipExhaustedBlocks();
    }

    @Override
    public void seek(byte[] target) throws IOException {
        if (!loadBlock(table.index().find(target))) {
            return;
        }
        block.seek(target);
        skipExhaustedBlocks();
    }

    @Override
    public void next() throws IOException {
        checkValid();
        block.next();
        skipExhaustedBlocks();
    }

    @Override
    public byte[] key() {
        checkValid();
        return block.key();
    }

    @Override
    public Value value() {
        checkValid();
        return block.value();
    }

    /** Nothing to release: the table reader is owned by the caller. */
    @Override
    public void close() {}

    /** Loads block {@code index}, or invalidates the cursor if it is past the last block. */
    private boolean loadBlock(int index) throws IOException {
        if (index >= table.blockCount()) {
            block = null;
            return false;
        }
        blockIndex = index;
        block = table.readBlock(index, useCache).iterator();
        return true;
    }

    private void skipExhaustedBlocks() throws IOException {
        while (block != null && !block.isValid()) {
            if (loadBlock(blockIndex + 1)) {
                block.seekToFirst();
            }
        }
    }

    private void checkValid() {
        if (!isValid()) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
    }
}
