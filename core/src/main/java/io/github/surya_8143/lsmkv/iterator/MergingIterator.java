package io.github.surya_8143.lsmkv.iterator;

import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.List;
import java.util.PriorityQueue;

/**
 * Merges several sorted cursors into one, the way an LSM-tree read sees all its layers at once.
 *
 * <p>Children are ordered <strong>newest first</strong> (memtable, immutable memtable, L0 tables from
 * newest to oldest, then deeper levels). A min-heap holds every valid child, ordered by its current
 * key and, for equal keys, by its rank, so the newest version of a key is always on top. {@link #next}
 * then advances <em>every</em> child sitting on that key, which drops the older, shadowed versions.
 * Each key therefore appears once, with its newest value. Tombstones are yielded like any other value:
 * the caller ({@link RangeIterator}, or compaction in Phase 5) decides what to do with them.
 *
 * <p>Cost: {@code O(log k)} heap work per child advanced, for {@code k} children. Not thread-safe;
 * closing it closes every child.
 */
public final class MergingIterator implements InternalIterator {

    private final List<? extends InternalIterator> children;
    private final PriorityQueue<Integer> heap;
    private int current = -1;

    /** Merges {@code children}, given newest first; the merge takes ownership of them. */
    public MergingIterator(List<? extends InternalIterator> children) {
        this.children = List.copyOf(children);
        this.heap = new PriorityQueue<>(Math.max(1, children.size()), (a, b) -> {
            int byKey = Bytes.compare(this.children.get(a).key(), this.children.get(b).key());
            return byKey != 0 ? byKey : Integer.compare(a, b);
        });
    }

    @Override
    public boolean isValid() {
        return current >= 0;
    }

    @Override
    public void seekToFirst() throws IOException {
        heap.clear();
        for (int i = 0; i < children.size(); i++) {
            children.get(i).seekToFirst();
            offer(i);
        }
        current = heap.isEmpty() ? -1 : heap.peek();
    }

    @Override
    public void seek(byte[] target) throws IOException {
        heap.clear();
        for (int i = 0; i < children.size(); i++) {
            children.get(i).seek(target);
            offer(i);
        }
        current = heap.isEmpty() ? -1 : heap.peek();
    }

    @Override
    public void next() throws IOException {
        if (current < 0) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
        byte[] key = children.get(current).key();
        while (!heap.isEmpty() && Bytes.compare(children.get(heap.peek()).key(), key) == 0) {
            int child = heap.poll();
            children.get(child).next();
            offer(child);
        }
        current = heap.isEmpty() ? -1 : heap.peek();
    }

    @Override
    public byte[] key() {
        if (current < 0) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
        return children.get(current).key();
    }

    @Override
    public Value value() {
        if (current < 0) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
        return children.get(current).value();
    }

    @Override
    public void close() {
        for (InternalIterator child : children) {
            child.close();
        }
    }

    private void offer(int child) {
        if (children.get(child).isValid()) {
            heap.add(child);
        }
    }
}
