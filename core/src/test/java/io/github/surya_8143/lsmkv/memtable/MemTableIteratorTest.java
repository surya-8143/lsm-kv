package io.github.surya_8143.lsmkv.memtable;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MemTableIteratorTest {

    private MemTable mem;

    @BeforeEach
    void fill() {
        mem = new MemTable();
        mem.put(utf8("b"), utf8("1"));
        mem.delete(utf8("d"));
        mem.put(utf8("f"), utf8("3"));
    }

    @Test
    void isInvalidUntilPositioned() {
        MemTableIterator it = mem.iterator();
        assertThat(it.isValid()).isFalse();
        assertThatThrownBy(it::key).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(it::value).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(it::next).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void visitsEveryEntryInOrderIncludingTombstones() {
        MemTableIterator it = mem.iterator();
        it.seekToFirst();
        assertThat(drain(it)).containsExactly("b=PUT(\"1\")", "d=TOMBSTONE", "f=PUT(\"3\")");
        assertThat(it.isValid()).isFalse();
    }

    @Test
    void seekLandsOnTheFirstKeyAtOrAfterTheTarget() {
        MemTableIterator it = mem.iterator();
        it.seek(utf8("a"));
        assertThat(Bytes.string(it.key())).isEqualTo("b");
        it.seek(utf8("b"));
        assertThat(Bytes.string(it.key())).isEqualTo("b");
        it.seek(utf8("c"));
        assertThat(Bytes.string(it.key())).isEqualTo("d");
        it.seek(utf8("f"));
        assertThat(Bytes.string(it.key())).isEqualTo("f");
        it.seek(utf8("g"));
        assertThat(it.isValid()).isFalse();
    }

    @Test
    void canSeekBackwardsAfterReachingTheEnd() {
        MemTableIterator it = mem.iterator();
        it.seekToFirst();
        drain(it);
        it.seek(utf8("a"));
        assertThat(Bytes.string(it.key())).isEqualTo("b");
    }

    @Test
    void anEntryKeepsTheValueItHadWhenTheCursorArrived() {
        MemTableIterator it = mem.iterator();
        it.seek(utf8("b"));
        mem.delete(utf8("b"));

        assertThat(it.value()).as("a reader checks for a tombstone, then reads the bytes").isEqualTo(Value.put(utf8("1")));
        assertThat(mem.get(utf8("b"))).isEqualTo(Value.TOMBSTONE);
        it.seek(utf8("b"));
        assertThat(it.value()).isEqualTo(Value.TOMBSTONE);
    }

    @Test
    void readsTheLiveTableSoKeysInsertedAheadOfTheCursorAreVisited() {
        MemTableIterator it = mem.iterator();
        it.seek(utf8("b"));
        mem.put(utf8("a"), utf8("behind"));
        mem.put(utf8("c"), utf8("ahead"));
        mem.put(utf8("f"), utf8("overwritten"));

        it.next();
        assertThat(drain(it)).containsExactly("c=PUT(\"ahead\")", "d=TOMBSTONE", "f=PUT(\"overwritten\")");
    }

    @Test
    void anEmptyMemtableHasNothingToVisit() {
        MemTableIterator it = new MemTable().iterator();
        it.seekToFirst();
        assertThat(it.isValid()).isFalse();
        it.seek(utf8("a"));
        assertThat(it.isValid()).isFalse();
    }

    private static List<String> drain(MemTableIterator it) {
        List<String> out = new ArrayList<>();
        for (; it.isValid(); it.next()) {
            out.add(Bytes.string(it.key()) + "=" + it.value());
        }
        return out;
    }
}
