package io.github.surya_8143.lsmkv.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.ToLongFunction;

/**
 * A least-recently-used cache with a capacity measured in weight (bytes, for blocks), written from
 * scratch.
 *
 * <p>A {@link HashMap} finds an entry's node in O(1); the nodes also form a doubly linked list in
 * recency order, between two sentinel nodes so that linking and unlinking never special-case the
 * ends:
 *
 * <pre>
 *   head ⇄ [most recent] ⇄ ... ⇄ [least recent] ⇄ tail
 * </pre>
 *
 * {@link #get} moves a hit to the front; {@link #put} inserts at the front and evicts from the back
 * until the total weight fits. Every operation is O(1). An entry heavier than the whole capacity is
 * never cached. Methods are {@code synchronized}; {@link ShardedLruCache} splits the lock 16 ways.
 *
 * @param <K> key type
 * @param <V> value type
 */
public final class LruCache<K, V> {

    private static final class Node<K, V> {
        K key;
        V value;
        long weight;
        Node<K, V> prev;
        Node<K, V> next;
    }

    private final long capacity;
    private final ToLongFunction<? super V> weigher;
    private final Runnable onEviction;
    private final HashMap<K, Node<K, V>> map = new HashMap<>();
    private final Node<K, V> head = new Node<>();
    private final Node<K, V> tail = new Node<>();
    private long weight;
    private long hits;
    private long misses;
    private long evictions;

    /**
     * Creates a cache holding at most {@code capacity} total weight.
     *
     * @param weigher the weight of a value, e.g. its size in bytes
     * @param onEviction run once per evicted entry, or {@code null}
     */
    public LruCache(long capacity, ToLongFunction<? super V> weigher, Runnable onEviction) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive, got " + capacity);
        }
        this.capacity = capacity;
        this.weigher = weigher;
        this.onEviction = onEviction;
        head.next = tail;
        tail.prev = head;
    }

    /** Returns the cached value and marks it most recently used, or returns {@code null}. */
    public synchronized V get(K key) {
        Node<K, V> node = map.get(key);
        if (node == null) {
            misses++;
            return null;
        }
        hits++;
        unlink(node);
        linkFirst(node);
        return node.value;
    }

    /** Caches {@code value}, replacing any old value, then evicts least recently used entries until it fits. */
    public synchronized void put(K key, V value) {
        long w = weigher.applyAsLong(value);
        Node<K, V> old = map.remove(key);
        if (old != null) {
            unlink(old);
            weight -= old.weight;
        }
        if (w > capacity) {
            return;
        }
        Node<K, V> node = new Node<>();
        node.key = key;
        node.value = value;
        node.weight = w;
        map.put(key, node);
        linkFirst(node);
        weight += w;
        while (weight > capacity) {
            Node<K, V> victim = tail.prev;
            unlink(victim);
            map.remove(victim.key);
            weight -= victim.weight;
            evictions++;
            if (onEviction != null) {
                onEviction.run();
            }
        }
    }

    /** Removes {@code key}, returning its value or {@code null}. */
    public synchronized V remove(K key) {
        Node<K, V> node = map.remove(key);
        if (node == null) {
            return null;
        }
        unlink(node);
        weight -= node.weight;
        return node.value;
    }

    /** Returns the total weight of the cached entries. */
    public synchronized long weight() {
        return weight;
    }

    /** Returns the number of cached entries. */
    public synchronized int size() {
        return map.size();
    }

    /** Returns the number of {@link #get} calls that found an entry. */
    public synchronized long hits() {
        return hits;
    }

    /** Returns the number of {@link #get} calls that found nothing. */
    public synchronized long misses() {
        return misses;
    }

    /** Returns the number of entries evicted to make room. */
    public synchronized long evictions() {
        return evictions;
    }

    /** Returns the keys from most to least recently used. For tests. */
    synchronized List<K> keysMostRecentFirst() {
        List<K> keys = new ArrayList<>(map.size());
        for (Node<K, V> n = head.next; n != tail; n = n.next) {
            keys.add(n.key);
        }
        return keys;
    }

    private void linkFirst(Node<K, V> node) {
        node.prev = head;
        node.next = head.next;
        head.next.prev = node;
        head.next = node;
    }

    private static <K, V> void unlink(Node<K, V> node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
        node.prev = null;
        node.next = null;
    }
}
