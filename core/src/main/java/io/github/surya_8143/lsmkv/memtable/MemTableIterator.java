package io.github.surya_8143.lsmkv.memtable;

import io.github.surya_8143.lsmkv.iterator.InternalIterator;

/**
 * A cursor over a {@link MemTable}'s entries in key order, tombstones included. It walks level 0
 * of the skip list; {@link #seek} uses the upper levels to jump close to the target first.
 *
 * <p>It reads the live skip list without a lock, while the writer keeps inserting (see
 * {@link SkipList}): keys inserted ahead of the cursor are visited, keys inserted behind it are not.
 * The value is read once, when the cursor arrives at an entry, so {@link #value()} can't change
 * between two calls. Otherwise a reader that checked for a tombstone and then read the bytes could
 * be handed a concurrent delete's empty bytes as a live value.
 */
public final class MemTableIterator implements InternalIterator {

    private final SkipList table;
    private SkipList.Node current;
    private Value value;

    MemTableIterator(SkipList table) {
        this.table = table;
    }

    @Override
    public boolean isValid() {
        return current != null;
    }

    @Override
    public void seekToFirst() {
        moveTo(table.first());
    }

    @Override
    public void seek(byte[] target) {
        moveTo(table.seekCeiling(target));
    }

    @Override
    public void next() {
        checkValid();
        moveTo(current.next(0));
    }

    @Override
    public byte[] key() {
        checkValid();
        return current.key();
    }

    @Override
    public Value value() {
        checkValid();
        return value;
    }

    /** Nothing to release: the cursor only references memory. */
    @Override
    public void close() {}

    private void moveTo(SkipList.Node node) {
        current = node;
        value = node == null ? null : node.value();
    }

    private void checkValid() {
        if (current == null) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
    }
}
