package io.github.surya_8143.lsmkv.iterator;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

class MergingIteratorTest {

    @Test
    void theNewestSourceWinsAndTombstonesAreYielded() throws IOException {
        MemTable newer = new MemTable();
        newer.put(utf8("a"), utf8("new"));
        newer.delete(utf8("b"));
        MemTable older = new MemTable();
        older.put(utf8("a"), utf8("old"));
        older.put(utf8("b"), utf8("old"));
        older.put(utf8("c"), utf8("old"));

        try (MergingIterator it = new MergingIterator(List.of(newer.iterator(), older.iterator()))) {
            assertThat(drain(it)).containsExactly("a=PUT(\"new\")", "b=TOMBSTONE", "c=PUT(\"old\")");
        }
    }

    @Test
    void noSourcesOrOnlyEmptySourcesYieldNothing() throws IOException {
        try (MergingIterator none = new MergingIterator(List.of())) {
            none.seekToFirst();
            assertThat(none.isValid()).isFalse();
        }
        try (MergingIterator empty = new MergingIterator(List.of(new MemTable().iterator(), new MemTable().iterator()))) {
            empty.seek(utf8("x"));
            assertThat(empty.isValid()).isFalse();
        }
    }

    @Test
    void seekPositionsEverySource() throws IOException {
        MemTable a = new MemTable();
        a.put(utf8("b"), utf8("1"));
        a.put(utf8("e"), utf8("1"));
        MemTable b = new MemTable();
        b.put(utf8("c"), utf8("2"));
        b.put(utf8("d"), utf8("2"));
        try (MergingIterator it = new MergingIterator(List.of(a.iterator(), b.iterator()))) {
            it.seek(utf8("c"));
            assertThat(drain(it)).containsExactly("c=PUT(\"2\")", "d=PUT(\"2\")", "e=PUT(\"1\")");
            it.seek(utf8("a"));
            assertThat(Bytes.string(it.key())).isEqualTo("b");
        }
    }

    @Test
    void closeClosesEverySource() {
        int[] closed = new int[1];
        InternalIterator counting = new MemTable().iterator();
        InternalIterator spy = new InternalIterator() {
            @Override public boolean isValid() { return counting.isValid(); }
            @Override public void seekToFirst() throws IOException { counting.seekToFirst(); }
            @Override public void seek(byte[] target) throws IOException { counting.seek(target); }
            @Override public void next() throws IOException { counting.next(); }
            @Override public byte[] key() { return counting.key(); }
            @Override public Value value() { return counting.value(); }
            @Override public void close() { closed[0]++; }
        };
        new MergingIterator(List.of(spy, spy)).close();
        assertThat(closed[0]).isEqualTo(2);
    }

    @Property
    void matchesNewestWinsSemanticsOverRandomOverlappingSources(@ForAll("sources") List<TreeMap<byte[], Value>> sources,
                                                                @ForAll("probes") List<byte[]> probes,
                                                                @ForAll MergingIterator.Strategy strategy) throws IOException {
        // The model: for each key, the value from the newest (lowest-index) source that has it.
        TreeMap<byte[], Value> model = new TreeMap<>(Bytes.COMPARATOR);
        for (int i = sources.size() - 1; i >= 0; i--) {
            model.putAll(sources.get(i));
        }
        List<InternalIterator> children = new ArrayList<>();
        for (TreeMap<byte[], Value> source : sources) {
            MemTable table = new MemTable();
            source.forEach((k, v) -> {
                if (v.tombstone()) {
                    table.delete(k);
                } else {
                    table.put(k, v.bytes());
                }
            });
            children.add(table.iterator());
        }

        try (MergingIterator it = new MergingIterator(children, strategy)) {
            it.seekToFirst();
            List<String> actual = new ArrayList<>();
            for (; it.isValid(); it.next()) {
                actual.add(Bytes.hex(it.key()) + "=" + it.value());
            }
            List<String> expected = new ArrayList<>();
            model.forEach((k, v) -> expected.add(Bytes.hex(k) + "=" + v));
            assertThat(actual).containsExactlyElementsOf(expected);

            for (byte[] probe : probes) {
                it.seek(probe);
                Map.Entry<byte[], Value> ceiling = model.ceilingEntry(probe);
                if (ceiling == null) {
                    assertThat(it.isValid()).isFalse();
                } else {
                    assertThat(Bytes.hex(it.key())).isEqualTo(Bytes.hex(ceiling.getKey()));
                    assertThat(it.value()).isEqualTo(ceiling.getValue());
                }
            }
        }
    }

    @Provide
    Arbitrary<List<TreeMap<byte[], Value>>> sources() {
        Arbitrary<Value> values = Arbitraries.oneOf(
                Arbitraries.bytes().array(byte[].class).ofMaxSize(4).map(Value::put),
                Arbitraries.just(Value.TOMBSTONE));
        Arbitrary<TreeMap<byte[], Value>> source = Combinators.combine(keys(), values).as(Map::entry)
                .list().ofMaxSize(40).map(list -> {
                    TreeMap<byte[], Value> map = new TreeMap<>(Bytes.COMPARATOR);
                    list.forEach(e -> map.put(e.getKey(), e.getValue()));
                    return map;
                });
        return source.list().ofMinSize(1).ofMaxSize(6);
    }

    @Provide
    Arbitrary<List<byte[]>> probes() {
        return keys().list().ofMaxSize(20);
    }

    private static Arbitrary<byte[]> keys() {
        return Arbitraries.integers().between(0, 60).map(i -> utf8(Integer.toString(i)));
    }

    private static List<String> drain(MergingIterator it) throws IOException {
        List<String> out = new ArrayList<>();
        if (!it.isValid()) {
            it.seekToFirst();
        }
        for (; it.isValid(); it.next()) {
            out.add(Bytes.string(it.key()) + "=" + it.value());
        }
        return out;
    }
}
