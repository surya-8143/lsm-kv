package io.github.surya_8143.lsmkv.iterator;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.List;

/**
 * A tournament tree of losers over {@code k} cursors, for k-way merging (Knuth, TAOCP vol. 3).
 *
 * <p>Leaves are the cursors; each internal node remembers the <em>loser</em> of the match played
 * there, and {@code tree[0]} holds the overall winner, the cursor with the smallest key. When the
 * winner advances, only the matches on its leaf-to-root path can change, and each of them is replayed
 * against the stored loser with a single comparison:
 *
 * <pre>
 *                tree[0] = winner
 *                    tree[1]                 internal nodes 1..k-1 hold losers;
 *            tree[2]         tree[3]         node n's children are 2n and 2n+1;
 *          leaf 4  leaf 5  leaf 6  leaf 7    cursor i sits at leaf k + i
 * </pre>
 *
 * That is {@code ⌈log2 k⌉} comparisons per output, about half of a binary heap's sift-down, which
 * compares against both children at every level. The leaves-at-{@code k + i} layout works for any
 * {@code k}, not just powers of two. Exhausted cursors lose to everything; equal keys go to the lower
 * index, i.e. the newer source. Not thread-safe.
 */
final class LoserTree {

    private final List<? extends InternalIterator> cursors;
    private final int k;
    private final int[] tree;
    private long comparisons;

    LoserTree(List<? extends InternalIterator> cursors) {
        this.cursors = cursors;
        this.k = cursors.size();
        this.tree = new int[Math.max(1, k)];
    }

    /** Plays every match from scratch; call after repositioning all cursors. */
    void build() {
        if (k == 0) {
            return;
        }
        int[] winners = new int[2 * k];
        for (int i = 0; i < k; i++) {
            winners[k + i] = i;
        }
        for (int node = k - 1; node >= 1; node--) {
            int a = winners[2 * node];
            int b = winners[2 * node + 1];
            if (beats(a, b)) {
                winners[node] = a;
                tree[node] = b;
            } else {
                winners[node] = b;
                tree[node] = a;
            }
        }
        tree[0] = k == 1 ? 0 : winners[1];
    }

    /** Returns the cursor with the smallest key, or -1 if every cursor is exhausted. */
    int winner() {
        if (k == 0) {
            return -1;
        }
        int w = tree[0];
        return cursors.get(w).isValid() ? w : -1;
    }

    /** Replays the matches on {@code cursor}'s path after it moved; it must be the current winner. */
    void replay(int cursor) {
        int winner = cursor;
        for (int node = (cursor + k) >>> 1; node >= 1; node >>>= 1) {
            if (beats(tree[node], winner)) {
                int loser = winner;
                winner = tree[node];
                tree[node] = loser;
            }
        }
        tree[0] = winner;
    }

    long comparisons() {
        return comparisons;
    }

    /** Returns whether cursor {@code a} ranks before cursor {@code b}. */
    private boolean beats(int a, int b) {
        InternalIterator x = cursors.get(a);
        InternalIterator y = cursors.get(b);
        if (!x.isValid()) {
            return false;
        }
        if (!y.isValid()) {
            return true;
        }
        comparisons++;
        int c = Bytes.compare(x.key(), y.key());
        return c < 0 || (c == 0 && a < b);
    }
}
