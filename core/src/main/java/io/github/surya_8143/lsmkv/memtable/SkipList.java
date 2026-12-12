package io.github.surya_8143.lsmkv.memtable;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.random.RandomGenerator;

/**
 * A sorted map from byte-array keys to {@link Value}s, implemented as a skip list (Pugh, 1990).
 *
 * <p>Every key lives in a node on level 0, a sorted linked list. Each node is also promoted to the
 * next level up with probability {@code p = 1/4}, so level {@code i} holds about {@code n/4^i}
 * nodes and acts as an "express lane" over the level below:
 *
 * <pre>
 *   level 2:  head ───────────────────────────► k7 ──────────────► null
 *   level 1:  head ────────► k3 ──────────────► k7 ────► k9 ─────► null
 *   level 0:  head ─► k1 ─► k3 ─► k4 ─► k5 ─► k7 ─► k8 ─► k9 ─► null
 * </pre>
 *
 * <p>A search starts at the top level of the head and moves right while the next key is smaller
 * than the target, dropping one level whenever it can't. That visits an expected
 * {@code O(log n)} nodes, and an insert is a search plus relinking one pointer per level of the
 * new node. A node has {@code 1/(1-p) = 4/3} pointers on average; p = 1/4 trades slightly longer
 * searches than p = 1/2 for 33% fewer pointers, the same choice LevelDB makes.
 *
 * <p>Heights come from an injected {@link RandomGenerator} so tests can be deterministic.
 * Heights are capped at {@value #MAX_HEIGHT}, enough for about 4<sup>12</sup> ≈ 16.7 million keys.
 *
 * <p>Keys are compared unsigned-lexicographically ({@link Bytes#compare}). Arrays are stored, not
 * copied: callers hand over ownership. There is no removal, because deleting a key in an LSM-tree
 * means writing a tombstone.
 *
 * <h2>Concurrency: one writer, lock-free readers</h2>
 *
 * <p>{@link #put} must be called by one thread at a time, with a happens-before edge between
 * successive writers (the store's commit leaders are ordered by the write queue's lock). Any number
 * of threads may call {@link #get}, {@link #seekCeiling} and iterate at the same time as the writer,
 * without taking a lock. The argument, in Java memory model terms:
 * <ul>
 *   <li><b>Publication.</b> A new node's key is final and its value and forward pointers are written
 *       before the node is linked. Linking is a volatile write ({@code preds[i].next.set(i, node)})
 *       and readers follow pointers with volatile reads, so a reader that reaches the node
 *       <em>happens-after</em> its construction: it never sees a half-built node.</li>
 *   <li><b>Bottom-up linking.</b> The node is linked on level 0 first, then upwards. A reader that
 *       finds it on level {@code i} can therefore drop to level {@code i-1} from it, because it is
 *       already linked there. A reader that misses it simply hasn't seen the insert yet: the insert
 *       takes effect, for {@code get}, when the level-0 link is written.</li>
 *   <li><b>Overwrites</b> are a volatile write of an immutable {@link Value}, so a reader sees the
 *       old or the new value, never a mix.</li>
 *   <li><b>Height.</b> {@code height} is volatile and raised before the taller node is linked. A
 *       reader that sees the new height early finds {@code null} in the head's new levels and drops
 *       down, which is harmless (LevelDB orders it the same way).</li>
 *   <li><b>No removal</b>, so a reader never stands on a node that has been unlinked, and nodes need
 *       no reclamation scheme: the garbage collector frees a memtable once nothing references it.</li>
 * </ul>
 * Readers may or may not see a concurrent insert or overwrite; whatever they see, each key appears
 * once on level 0, in order.
 */
public final class SkipList {

    /** The tallest tower a node can have. */
    static final int MAX_HEIGHT = 12;

    /** A node is promoted one more level with probability {@code 1/BRANCHING}. */
    static final int BRANCHING = 4;

    /** Estimated fixed cost of a node object, used by {@link #approximateBytes()}. */
    static final int NODE_OVERHEAD_BYTES = 48;

    /** Estimated cost of one level of a node's tower, used by {@link #approximateBytes()}. */
    static final int BYTES_PER_LEVEL = 16;

    /**
     * A key, its current value and one forward pointer per level of the node's tower. The value and
     * the pointers are volatile (an {@link AtomicReferenceArray} gives volatile semantics per
     * element) so that readers can follow them without a lock.
     */
    static final class Node {
        final byte[] key;
        volatile Value value;
        final AtomicReferenceArray<Node> next;

        Node(byte[] key, Value value, int height) {
            this.key = key;
            this.value = value;
            this.next = new AtomicReferenceArray<>(height);
        }

        byte[] key() {
            return key;
        }

        Value value() {
            return value;
        }

        int height() {
            return next.length();
        }

        Node next(int level) {
            return next.get(level);
        }
    }

    private final Node head = new Node(null, null, MAX_HEIGHT);
    private final RandomGenerator random;
    // Written only by the writer; volatile so readers on other threads see current values.
    private volatile int height = 1;
    private volatile int size;
    private volatile long approximateBytes;

    /** Creates an empty list with randomly seeded node heights. */
    public SkipList() {
        this(new SplittableRandom());
    }

    /** Creates an empty list that draws node heights from {@code random}. */
    public SkipList(RandomGenerator random) {
        this.random = Objects.requireNonNull(random, "random");
    }

    /**
     * Maps {@code key} to {@code value}, replacing any existing value for the key. One writer at a
     * time (see the class documentation); readers may run concurrently.
     *
     * @return the previous value, or {@code null} if the key was absent
     */
    public Value put(byte[] key, Value value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        Node[] preds = new Node[MAX_HEIGHT];
        Node found = findGreaterOrEqual(key, preds);
        if (found != null && Bytes.compare(found.key, key) == 0) {
            Value previous = found.value;
            found.value = value; // one volatile write of an immutable value
            approximateBytes += value.bytes().length - previous.bytes().length;
            return previous;
        }

        int nodeHeight = randomHeight();
        int currentHeight = height;
        if (nodeHeight > currentHeight) {
            for (int level = currentHeight; level < nodeHeight; level++) {
                preds[level] = head;
            }
            height = nodeHeight;
        }
        // Build the node completely: no reader can reach it yet, so plain writes would do; the
        // volatile links below publish them.
        Node node = new Node(key, value, nodeHeight);
        for (int level = 0; level < nodeHeight; level++) {
            node.next.setPlain(level, preds[level].next(level));
        }
        // Link it bottom-up: once a reader sees it on a level, it is already on every level below.
        for (int level = 0; level < nodeHeight; level++) {
            preds[level].next.set(level, node);
        }
        size++;
        approximateBytes += (long) key.length + value.bytes().length
                + (long) BYTES_PER_LEVEL * nodeHeight + NODE_OVERHEAD_BYTES;
        return null;
    }

    /** Returns the value for {@code key}, or {@code null} if the key is absent. */
    public Value get(byte[] key) {
        Node node = findGreaterOrEqual(key, null);
        return node != null && Bytes.compare(node.key, key) == 0 ? node.value : null;
    }

    /** Returns the number of distinct keys. */
    public int size() {
        return size;
    }

    /** Returns whether the list holds no keys. */
    public boolean isEmpty() {
        return size == 0;
    }

    /**
     * Estimates the memory the list uses: for each node, its key and value bytes plus
     * {@value #BYTES_PER_LEVEL} bytes per tower level plus {@value #NODE_OVERHEAD_BYTES} bytes of
     * fixed overhead. The store compares this with {@code memtableSize} to decide when to flush.
     */
    public long approximateBytes() {
        return approximateBytes;
    }

    /** Returns the first node whose key is {@code >= key}, or {@code null} if there is none. */
    Node seekCeiling(byte[] key) {
        return findGreaterOrEqual(key, null);
    }

    /** Returns the node with the smallest key, or {@code null} if the list is empty. */
    Node first() {
        return head.next(0);
    }

    /** The sentinel head node, whose tower is full height. For tests. */
    Node head() {
        return head;
    }

    /**
     * Walks down from the top level and returns the first node with key {@code >= key}. If
     * {@code preds} is non-null, {@code preds[i]} receives the last node on level {@code i} whose key
     * is {@code < key}: the nodes whose pointers an insert must update.
     */
    private Node findGreaterOrEqual(byte[] key, Node[] preds) {
        Node x = head;
        int level = height - 1;
        while (true) {
            Node next = x.next(level);
            if (next != null && Bytes.compare(next.key, key) < 0) {
                x = next;
            } else {
                if (preds != null) {
                    preds[level] = x;
                }
                if (level == 0) {
                    return next;
                }
                level--;
            }
        }
    }

    private int randomHeight() {
        int h = 1;
        while (h < MAX_HEIGHT && random.nextInt(BRANCHING) == 0) {
            h++;
        }
        return h;
    }

    /** Returns how many nodes are linked on each level, {@code [0]} being the bottom. For tests. */
    int[] levelCounts() {
        int[] counts = new int[MAX_HEIGHT];
        for (int level = 0; level < MAX_HEIGHT; level++) {
            for (Node n = head.next(level); n != null; n = n.next(level)) {
                counts[level]++;
            }
        }
        return counts;
    }

    /**
     * Verifies the structure and throws {@link IllegalStateException} on the first violation:
     * every level is strictly increasing; a node is linked on level {@code i} only if its height is
     * greater than {@code i}; every node on level {@code i} is also on level {@code i-1}; each level
     * holds exactly the nodes tall enough for it; and {@link #size()} and {@link #approximateBytes()}
     * match the contents. Runs in {@code O(n · MAX_HEIGHT)}. For tests.
     */
    void checkInvariants() {
        int[] tallEnough = new int[MAX_HEIGHT];
        long bytes = 0;
        for (Node n = head.next(0); n != null; n = n.next(0)) {
            for (int level = 0; level < n.height(); level++) {
                tallEnough[level]++;
            }
            bytes += (long) n.key.length + n.value.bytes().length
                    + (long) BYTES_PER_LEVEL * n.height() + NODE_OVERHEAD_BYTES;
        }

        for (int level = 0; level < MAX_HEIGHT; level++) {
            if (level >= height && head.next(level) != null) {
                fail("level %d is above the list height %d but not empty", level, height);
            }
            Node below = level > 0 ? head.next(level - 1) : null;
            byte[] previousKey = null;
            int count = 0;
            for (Node n = head.next(level); n != null; n = n.next(level)) {
                if (n.height() <= level) {
                    fail("node %s has height %d but is linked on level %d", Bytes.describe(n.key), n.height(), level);
                }
                if (previousKey != null && Bytes.compare(previousKey, n.key) >= 0) {
                    fail("level %d is not strictly increasing at %s", level, Bytes.describe(n.key));
                }
                if (level > 0) {
                    while (below != null && below != n) {
                        below = below.next(level - 1);
                    }
                    if (below == null) {
                        fail("node %s on level %d is missing from level %d", Bytes.describe(n.key), level, level - 1);
                    }
                }
                previousKey = n.key;
                count++;
            }
            if (count != tallEnough[level]) {
                fail("level %d links %d nodes but %d nodes are tall enough for it", level, count, tallEnough[level]);
            }
        }
        if (size != tallEnough[0]) {
            fail("size is %d but level 0 holds %d nodes", size, tallEnough[0]);
        }
        if (approximateBytes != bytes) {
            fail("approximateBytes is %d but the nodes add up to %d", approximateBytes, bytes);
        }
    }

    private static void fail(String format, Object... args) {
        throw new IllegalStateException(format.formatted(args));
    }
}
