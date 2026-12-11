package io.github.surya_8143.lsmkv.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.WriteBatch;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.stream.Collectors;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Tuple;
import net.jqwik.api.Tuple.Tuple2;

/**
 * Model-based testing for {@link KvStore}: random operation sequences are applied both to the store
 * and to a {@code TreeMap} (the oracle), and every read must agree.
 *
 * <p>A {@code TreeMap} with unsigned byte order is obviously correct, so any disagreement is a bug in
 * the store. When a sequence fails, jqwik shrinks it to a minimal failing sequence, usually a handful
 * of operations.
 *
 * <p>Keys come from a fixed 200-key space mixing {@code k%03d} strings, prefixes of them ({@code k1},
 * {@code k10}, ...), 4-byte big-endian integers (some with the high bit set) and odd bytes such as
 * {@code 0x00} and {@code 0xFF}, so that unsigned ordering and prefix handling get exercised. Half the
 * picks come from the first {@value #HOT_KEYS} keys, so overwrites and deletes of the same key are
 * common. Values are usually 0-64 bytes and occasionally 1-8 KiB.
 *
 * <p>{@code Reopen}, {@code Flush} and {@code CompactAll} only appear when the matching
 * {@link Capability} is enabled; each phase turns on the ones its store supports.
 */
public final class OracleModel {

    /** Number of keys in {@link #KEY_SPACE}. */
    public static final int KEY_SPACE_SIZE = 200;

    /** Half of all key picks come from the first this-many keys. */
    public static final int HOT_KEYS = 20;

    /** The fixed key space, interleaved so the hot keys include every kind of key. */
    public static final List<byte[]> KEY_SPACE = buildKeySpace();

    private OracleModel() {}

    /** Store operations beyond plain reads and writes, switched on per phase. */
    public enum Capability {
        /** Close the store and open it again from disk. */
        REOPEN,
        /** Flush the memtable to an on-disk table. */
        FLUSH,
        /** Compact every level down to the bottom. */
        COMPACT_ALL
    }

    /** One step of a generated sequence. */
    public sealed interface Op permits Write, Get, Scan, Batch, Reopen, Flush, CompactAll {}

    /** An operation that may appear inside a {@link Batch}. */
    public sealed interface Write extends Op permits Put, Delete {}

    /** Put a value. */
    public record Put(byte[] key, byte[] value) implements Write {
        @Override
        public String toString() {
            return "Put(" + Bytes.describe(key) + ", " + describeValue(value) + ")";
        }
    }

    /** Delete a key. */
    public record Delete(byte[] key) implements Write {
        @Override
        public String toString() {
            return "Delete(" + Bytes.describe(key) + ")";
        }
    }

    /** Read a key and compare with the oracle. */
    public record Get(byte[] key) implements Op {
        @Override
        public String toString() {
            return "Get(" + Bytes.describe(key) + ")";
        }
    }

    /** Scan up to {@code limit} entries of {@code [start, end)}; {@code null} bounds are unbounded. */
    public record Scan(byte[] start, byte[] end, int limit) implements Op {
        @Override
        public String toString() {
            return "Scan(" + (start == null ? "-inf" : Bytes.describe(start)) + ", "
                    + (end == null ? "+inf" : Bytes.describe(end)) + ", limit " + limit + ")";
        }
    }

    /** Apply several writes atomically. */
    public record Batch(List<Write> writes) implements Op {
        @Override
        public String toString() {
            return "Batch" + writes;
        }
    }

    /** Close and reopen the store. */
    public record Reopen() implements Op {}

    /** Flush the memtable. */
    public record Flush() implements Op {}

    /** Compact everything. */
    public record CompactAll() implements Op {}

    /** The store under test, plus the hooks for operations that need its internals. */
    public interface Target {

        /** Returns the current store instance; it changes after {@link #reopen()}. */
        KvStore store();

        /** Closes the store and opens it again from the same directory. */
        void reopen() throws IOException;

        /** Flushes the memtable to disk. */
        void flush() throws IOException;

        /** Compacts every level. */
        void compactAll() throws IOException;
    }

    /** Generates sequences of 1-150 operations using only the enabled capabilities. */
    public static Arbitrary<List<Op>> operations(Set<Capability> capabilities) {
        Arbitrary<byte[]> key = Arbitraries.frequencyOf(
                Tuple.of(1, Arbitraries.of(KEY_SPACE)),
                Tuple.of(1, Arbitraries.of(KEY_SPACE.subList(0, HOT_KEYS))));
        Arbitrary<byte[]> value = Arbitraries.frequencyOf(
                Tuple.of(19, Arbitraries.bytes().array(byte[].class).ofMaxSize(64)),
                Tuple.of(1, Arbitraries.bytes().array(byte[].class).ofMinSize(1024).ofMaxSize(8192)));
        Arbitrary<Write> write = Arbitraries.frequencyOf(
                Tuple.of(3, Combinators.combine(key, value).as(Put::new)),
                Tuple.of(1, key.map(Delete::new)));

        List<Tuple2<Integer, Arbitrary<Op>>> choices = new ArrayList<>();
        choices.add(Tuple.of(40, Combinators.combine(key, value).as(Put::new)));
        choices.add(Tuple.of(12, key.map(Delete::new)));
        choices.add(Tuple.of(20, key.map(Get::new)));
        choices.add(Tuple.of(8, Combinators.combine(key.injectNull(0.25), key.injectNull(0.25),
                Arbitraries.integers().between(1, 250)).as(Scan::new)));
        choices.add(Tuple.of(10, write.list().ofMinSize(1).ofMaxSize(10).map(Batch::new)));
        if (capabilities.contains(Capability.REOPEN)) {
            choices.add(Tuple.of(2, Arbitraries.just(new Reopen())));
        }
        if (capabilities.contains(Capability.FLUSH)) {
            choices.add(Tuple.of(4, Arbitraries.just(new Flush())));
        }
        if (capabilities.contains(Capability.COMPACT_ALL)) {
            choices.add(Tuple.of(2, Arbitraries.just(new CompactAll())));
        }
        return Arbitraries.frequencyOf(choices).list().ofMinSize(1).ofMaxSize(150);
    }

    /**
     * Applies {@code ops} to the target's store and to a {@code TreeMap}, asserting that every
     * {@code Get}, every {@code Scan} and a final full scan agree.
     *
     * @throws AssertionError naming the first operation whose result differs
     */
    public static void run(List<Op> ops, Target target) throws IOException {
        TreeMap<byte[], byte[]> model = new TreeMap<>(Bytes.COMPARATOR);
        for (int i = 0; i < ops.size(); i++) {
            Op op = ops.get(i);
            String where = "op #" + i + " " + op;
            KvStore store = target.store();
            switch (op) {
                case Put(byte[] key, byte[] value) -> {
                    store.put(key, value);
                    model.put(key, value);
                }
                case Delete(byte[] key) -> {
                    store.delete(key);
                    model.remove(key);
                }
                case Get(byte[] key) -> assertThat(store.get(key)).as(where).isEqualTo(model.get(key));
                case Scan(byte[] start, byte[] end, int limit) -> assertScan(where, store, model, start, end, limit);
                case Batch(List<Write> writes) -> {
                    WriteBatch batch = new WriteBatch();
                    for (Write w : writes) {
                        switch (w) {
                            case Put(byte[] key, byte[] value) -> batch.put(key, value);
                            case Delete(byte[] key) -> batch.delete(key);
                        }
                    }
                    store.write(batch);
                    for (Write w : writes) {
                        switch (w) {
                            case Put(byte[] key, byte[] value) -> model.put(key, value);
                            case Delete(byte[] key) -> model.remove(key);
                        }
                    }
                }
                case Reopen() -> target.reopen();
                case Flush() -> target.flush();
                case CompactAll() -> target.compactAll();
            }
        }
        assertScan("final full scan", target.store(), model, null, null, Integer.MAX_VALUE);
    }

    private static void assertScan(String where, KvStore store, TreeMap<byte[], byte[]> model,
                                   byte[] start, byte[] end, int limit) throws IOException {
        List<KvEntry> actual = new ArrayList<>();
        try (KvIterator it = store.scan(start, end)) {
            while (actual.size() < limit && it.hasNext()) {
                actual.add(it.next());
            }
        }
        List<KvEntry> expected = range(model, start, end).entrySet().stream()
                .limit(limit)
                .map(e -> new KvEntry(e.getKey(), e.getValue()))
                .toList();
        assertThat(actual).as(where).containsExactlyElementsOf(expected);
    }

    private static SortedMap<byte[], byte[]> range(TreeMap<byte[], byte[]> model, byte[] start, byte[] end) {
        if (start != null && end != null) {
            return Bytes.compare(start, end) >= 0 ? Collections.emptySortedMap() : model.subMap(start, end);
        }
        if (start != null) {
            return model.tailMap(start);
        }
        return end != null ? model.headMap(end) : model;
    }

    private static String describeValue(byte[] value) {
        return value.length <= 16 ? Bytes.describe(value) : "<" + value.length + " bytes>";
    }

    private static List<byte[]> buildKeySpace() {
        List<byte[]> strings = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            strings.add(Bytes.utf8("k%03d".formatted(i)));
        }
        List<byte[]> prefixesAndOddities = new ArrayList<>(List.of(
                Bytes.utf8("k"), Bytes.utf8("k0"), Bytes.utf8("k1"), Bytes.utf8("k10"), Bytes.utf8("k100"),
                Bytes.utf8("k9"), Bytes.utf8("k99"), Bytes.utf8("k0000"), Bytes.utf8("k1000"),
                new byte[] {'k', '1', 0x00}, new byte[] {'k', (byte) 0xFF}, Bytes.utf8("j"), Bytes.utf8("l"),
                new byte[] {0x00}, new byte[] {(byte) 0xFF}, new byte[] {(byte) 0xFF, (byte) 0xFF}));
        List<byte[]> integers = new ArrayList<>();
        for (int special : new int[] {0, 1, 127, 128, 255, 256, 65_535, 65_536, Integer.MAX_VALUE,
                Integer.MIN_VALUE, -1, 0x6B30_3030}) {
            integers.add(bigEndian(special));
        }
        for (int i = 1; integers.size() < KEY_SPACE_SIZE; i++) {
            integers.add(bigEndian(i * 0x9E37_79B9));
        }

        // Interleave the three kinds, dropping duplicates (0x6B303030 is the same bytes as "k000").
        Map<String, byte[]> unique = new LinkedHashMap<>();
        List<List<byte[]>> kinds = List.of(strings, prefixesAndOddities, integers);
        for (int i = 0; unique.size() < KEY_SPACE_SIZE; i++) {
            for (List<byte[]> kind : kinds) {
                if (i < kind.size() && unique.size() < KEY_SPACE_SIZE) {
                    unique.putIfAbsent(Bytes.hex(kind.get(i)), kind.get(i));
                }
            }
        }
        return List.copyOf(unique.values());
    }

    private static byte[] bigEndian(int value) {
        return new byte[] {(byte) (value >>> 24), (byte) (value >>> 16), (byte) (value >>> 8), (byte) value};
    }

    /** Lists the distinct kinds of keys among the first {@code n} keys, for the self-test. */
    static Set<String> kindsAmongFirst(int n) {
        return KEY_SPACE.subList(0, n).stream().map(OracleModel::kindOf).collect(Collectors.toSet());
    }

    private static String kindOf(byte[] key) {
        String text = Bytes.string(key);
        if (text.matches("k\\d{3}")) {
            return "string";
        }
        return key.length == 4 && !text.matches("k\\d*") ? "integer" : "prefix-or-oddity";
    }
}
