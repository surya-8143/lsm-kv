package io.github.surya_8143.lsmkv.iterator;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.SortedMap;
import java.util.TreeMap;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RangeIteratorTest {

    private MemTable mem;

    @BeforeEach
    void fill() {
        mem = new MemTable();
        mem.put(utf8("a"), utf8("1"));
        mem.delete(utf8("b"));
        mem.put(utf8("c"), utf8("3"));
        mem.put(utf8("d"), utf8("4"));
        mem.delete(utf8("e"));
        mem.put(utf8("f"), utf8("6"));
    }

    @Test
    void unboundedScanSkipsTombstones() throws IOException {
        assertThat(scan(null, null)).containsExactly("a", "c", "d", "f");
    }

    @Test
    void startIsInclusive() throws IOException {
        assertThat(scan("c", null)).containsExactly("c", "d", "f");
        assertThat(scan("b", null)).as("start on a tombstone").containsExactly("c", "d", "f");
        assertThat(scan("bb", null)).as("start between keys").containsExactly("c", "d", "f");
    }

    @Test
    void endIsExclusive() throws IOException {
        assertThat(scan(null, "d")).containsExactly("a", "c");
        assertThat(scan(null, "e")).containsExactly("a", "c", "d");
        assertThat(scan(null, "f")).containsExactly("a", "c", "d");
        assertThat(scan(null, "ff")).containsExactly("a", "c", "d", "f");
    }

    @Test
    void bothBounds() throws IOException {
        assertThat(scan("c", "f")).containsExactly("c", "d");
        assertThat(scan("a", "b")).containsExactly("a");
    }

    @Test
    void emptyRanges() throws IOException {
        assertThat(scan("d", "d")).as("start == end").isEmpty();
        assertThat(scan("e", "c")).as("start > end").isEmpty();
        assertThat(scan("g", null)).as("start after the last key").isEmpty();
        assertThat(scan("b", "c")).as("only a tombstone in range").isEmpty();
    }

    @Test
    void aMemtableOfOnlyTombstonesScansEmpty() throws IOException {
        MemTable deletes = new MemTable();
        deletes.delete(utf8("x"));
        deletes.delete(utf8("y"));
        try (RangeIterator it = new RangeIterator(deletes.iterator(), null, null)) {
            assertThat(it.hasNext()).isFalse();
        }
    }

    @Test
    void entriesCarryValuesAndAreCopies() throws IOException {
        try (RangeIterator it = new RangeIterator(mem.iterator(), null, null)) {
            KvEntry first = it.next();
            assertThat(first).isEqualTo(new KvEntry(utf8("a"), utf8("1")));
            first.key()[0] = 'z';
            first.value()[0] = '9';
        }
        assertThat(mem.get(utf8("a"))).isEqualTo(Value.put(utf8("1")));
    }

    @Test
    void nextPastTheEndThrows() throws IOException {
        try (RangeIterator it = new RangeIterator(mem.iterator(), utf8("f"), null)) {
            it.next();
            assertThat(it.hasNext()).isFalse();
            assertThatThrownBy(it::next).isInstanceOf(NoSuchElementException.class);
        }
    }

    @Test
    void closeEndsIterationAndClosesTheSourceOnce() throws IOException {
        RecordingIterator source = new RecordingIterator(mem.iterator());
        RangeIterator it = new RangeIterator(source, null, null);
        assertThat(it.hasNext()).isTrue();
        it.close();
        it.close();
        assertThat(it.hasNext()).isFalse();
        assertThat(source.closeCount).isEqualTo(1);
    }

    @Test
    void constructorClosesTheSourceIfPositioningFails() {
        RecordingIterator source = new RecordingIterator(mem.iterator());
        source.failOnMove = true;
        assertThatThrownBy(() -> new RangeIterator(source, null, null)).isInstanceOf(IOException.class);
        assertThat(source.closeCount).isEqualTo(1);
    }

    @Test
    void anErrorWhileAdvancingSurfacesAsUncheckedAndKeepsTheReturnedEntry() throws IOException {
        RecordingIterator source = new RecordingIterator(mem.iterator());
        try (RangeIterator it = new RangeIterator(source, null, null)) {
            source.failOnMove = true;
            assertThat(it.next().key()).isEqualTo(utf8("a"));
            assertThatThrownBy(it::hasNext).isInstanceOf(UncheckedIOException.class);
        }
    }

    @Property
    void matchesATreeMapWithinAnyBounds(@ForAll("writes") List<byte[][]> writes,
                                        @ForAll("bounds") byte[] start,
                                        @ForAll("bounds") byte[] end) throws IOException {
        MemTable table = new MemTable();
        TreeMap<byte[], byte[]> model = new TreeMap<>(Bytes.COMPARATOR);
        for (byte[][] write : writes) {
            if (write.length == 1) {
                table.delete(write[0]);
                model.remove(write[0]);
            } else {
                table.put(write[0], write[1]);
                model.put(write[0], write[1]);
            }
        }

        List<String> actual = new ArrayList<>();
        try (RangeIterator it = new RangeIterator(table.iterator(), start, end)) {
            it.forEachRemaining(e -> actual.add(Bytes.hex(e.key()) + "=" + Bytes.hex(e.value())));
        }
        List<String> expected = new ArrayList<>();
        expectedRange(model, start, end).forEach((k, v) -> expected.add(Bytes.hex(k) + "=" + Bytes.hex(v)));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    /** Each write is {key} for a delete or {key, value} for a put. */
    @Provide
    Arbitrary<List<byte[][]>> writes() {
        Arbitrary<byte[][]> put = Combinators.combine(keys(), Arbitraries.bytes().array(byte[].class).ofMaxSize(4))
                .as((k, v) -> new byte[][] {k, v});
        Arbitrary<byte[][]> delete = keys().map(k -> new byte[][] {k});
        return Arbitraries.frequencyOf(Tuple.of(3, put), Tuple.of(1, delete)).list().ofMaxSize(100);
    }

    @Provide
    Arbitrary<byte[]> bounds() {
        return keys().injectNull(0.3);
    }

    private static Arbitrary<byte[]> keys() {
        return Arbitraries.integers().between(0, 60).map(i -> utf8(Integer.toString(i)));
    }

    private static SortedMap<byte[], byte[]> expectedRange(TreeMap<byte[], byte[]> model, byte[] start, byte[] end) {
        if (start != null && end != null) {
            return Bytes.compare(start, end) >= 0 ? new TreeMap<>(Bytes.COMPARATOR) : model.subMap(start, end);
        }
        if (start != null) {
            return model.tailMap(start);
        }
        return end != null ? model.headMap(end) : model;
    }

    private List<String> scan(String start, String end) throws IOException {
        List<String> keys = new ArrayList<>();
        try (RangeIterator it = new RangeIterator(mem.iterator(),
                start == null ? null : utf8(start), end == null ? null : utf8(end))) {
            while (it.hasNext()) {
                keys.add(Bytes.string(it.next().key()));
            }
        }
        return keys;
    }

    /** Delegates to another iterator, counts close calls and can be told to fail on every move. */
    private static final class RecordingIterator implements InternalIterator {
        private final InternalIterator delegate;
        int closeCount;
        boolean failOnMove;

        RecordingIterator(InternalIterator delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean isValid() {
            return delegate.isValid();
        }

        @Override
        public void seekToFirst() throws IOException {
            maybeFail();
            delegate.seekToFirst();
        }

        @Override
        public void seek(byte[] target) throws IOException {
            maybeFail();
            delegate.seek(target);
        }

        @Override
        public void next() throws IOException {
            maybeFail();
            delegate.next();
        }

        @Override
        public byte[] key() {
            return delegate.key();
        }

        @Override
        public Value value() {
            return delegate.value();
        }

        @Override
        public void close() {
            closeCount++;
            delegate.close();
        }

        private void maybeFail() throws IOException {
            if (failOnMove) {
                throw new IOException("injected failure");
            }
        }
    }
}
