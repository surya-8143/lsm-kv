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
 * newest to oldest, then deeper levels). The merge always exposes the child with the smallest key,
 * and for equal keys the lowest rank, so the newest version of a key comes first. {@link #next} then
 * advances <em>every</em> child sitting on that key, which drops the older, shadowed versions. Each
 * key therefore appears once, with its newest value. Tombstones are yielded like any other value: the
 * caller ({@link RangeIterator}, or compaction in Phase 5) decides what to do with them.
 *
 * <p>Two ways to find the smallest child (see {@link Strategy}): a binary min-heap, or a
 * {@link LoserTree}, which needs about half the key comparisons per entry. Not thread-safe; closing
 * it closes every child.
 */
public final class MergingIterator implements InternalIterator {

    /** How the smallest child is found. */
    public enum Strategy {
        /** A {@link PriorityQueue}: about 2·log2(k) comparisons per child advanced. */
        HEAP,
        /** A {@link LoserTree}: about log2(k) comparisons per child advanced. */
        LOSER_TREE
    }

    /**
     * The strategy {@link #MergingIterator(List)} uses: the loser tree, which made half the
     * comparisons and was 1.5-2x faster than the heap for 5 of 6 tested k in {@code MergeBench}
     * (docs/BENCHMARKS.md).
     */
    public static final Strategy DEFAULT_STRATEGY = Strategy.LOSER_TREE;

    private final List<? extends InternalIterator> children;
    private final Strategy strategy;
    private final PriorityQueue<Integer> heap;
    private final LoserTree tree;
    private long heapComparisons;
    private int current = -1;

    /** Merges {@code children}, given newest first, with the default strategy. */
    public MergingIterator(List<? extends InternalIterator> children) {
        this(children, DEFAULT_STRATEGY);
    }

    /** Merges {@code children}, given newest first; the merge takes ownership of them. */
    public MergingIterator(List<? extends InternalIterator> children, Strategy strategy) {
        this.children = List.copyOf(children);
        this.strategy = strategy;
        if (strategy == Strategy.HEAP) {
            this.heap = new PriorityQueue<>(Math.max(1, children.size()), (a, b) -> {
                heapComparisons++;
                int byKey = Bytes.compare(this.children.get(a).key(), this.children.get(b).key());
                return byKey != 0 ? byKey : Integer.compare(a, b);
            });
            this.tree = null;
        } else {
            this.heap = null;
            this.tree = new LoserTree(this.children);
        }
    }

    @Override
    public boolean isValid() {
        return current >= 0;
    }

    @Override
    public void seekToFirst() throws IOException {
        for (InternalIterator child : children) {
            child.seekToFirst();
        }
        rebuild();
    }

    @Override
    public void seek(byte[] target) throws IOException {
        for (InternalIterator child : children) {
            child.seek(target);
        }
        rebuild();
    }

    @Override
    public void next() throws IOException {
        if (current < 0) {
            throw new IllegalStateException("iterator is not positioned on an entry");
        }
        byte[] key = children.get(current).key();
        if (strategy == Strategy.HEAP) {
            while (!heap.isEmpty() && Bytes.compare(children.get(heap.peek()).key(), key) == 0) {
                int child = heap.poll();
                children.get(child).next();
                offer(child);
            }
            current = heap.isEmpty() ? -1 : heap.peek();
        } else {
            while (current >= 0 && Bytes.compare(children.get(current).key(), key) == 0) {
                children.get(current).next();
                tree.replay(current);
                current = tree.winner();
            }
        }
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

    /** Returns the key comparisons made to order the children so far. For tests and benchmarks. */
    public long comparisons() {
        return strategy == Strategy.HEAP ? heapComparisons : tree.comparisons();
    }

    private void rebuild() {
        if (strategy == Strategy.HEAP) {
            heap.clear();
            for (int i = 0; i < children.size(); i++) {
                offer(i);
            }
            current = heap.isEmpty() ? -1 : heap.peek();
        } else {
            tree.build();
            current = tree.winner();
        }
    }

    private void offer(int child) {
        if (children.get(child).isValid()) {
            heap.add(child);
        }
    }
}
