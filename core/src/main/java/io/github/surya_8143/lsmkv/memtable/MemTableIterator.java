package io.github.surya_8143.lsmkv.memtable;

import io.github.surya_8143.lsmkv.iterator.InternalIterator;

/**
 * A cursor over a {@link MemTable}'s entries in key order, tombstones included. It walks level 0
 * of the skip list; {@link #seek} uses the upper levels to jump close to the target first.
 *
 * <p>It reads the live skip list, so the store must stop writes to the table while the cursor is in
 * use (Phases 1-4 do this with a lock).
 */
public final class MemTableIterator implements InternalIterator {

    private final SkipList table;
    private SkipList.Node current;

    MemTableIterator(SkipList table) {
        this.table = table;
    }

    @Override
    public boolean isValid() {
        return current != null;
    }

    @Override
    public void seekToFirst() {
        current = table.first();
    }

    @Override
    public void seek(byte[] target) {
        current = table.seekCeiling(target);
    }

    @Override
    public void next() {
        checkValid();
        current = current.next(0);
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

    /** Nothing to release: the cursor only references memory. */
    @Override
    public void close() {}

    private void checkValid() {
        if (current == null) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
    }
}
