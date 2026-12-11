package io.github.surya_8143.lsmkv.iterator;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.memtable.MemTable;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SortedArrayIteratorTest {

    @Test
    void copiesOnlyTheRangeAndStaysFrozenWhileTheSourceChanges() throws IOException {
        MemTable mem = new MemTable();
        for (String k : List.of("a", "b", "c", "d", "e")) {
            mem.put(utf8(k), utf8(k.toUpperCase()));
        }
        mem.delete(utf8("c"));

        SortedArrayIterator copy = SortedArrayIterator.copyOf(mem.iterator(), utf8("b"), utf8("e"));
        mem.put(utf8("bb"), utf8("later"));
        mem.delete(utf8("b"));

        assertThat(copy.size()).isEqualTo(3);
        assertThat(keys(copy)).containsExactly("b", "c", "d");
        copy.seek(utf8("c"));
        assertThat(copy.value()).as("tombstones are copied").isEqualTo(Value.TOMBSTONE);
        copy.seek(utf8("bz"));
        assertThat(Bytes.string(copy.key())).isEqualTo("c");
        copy.seek(utf8("z"));
        assertThat(copy.isValid()).isFalse();
        assertThatThrownBy(copy::key).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(copy::next).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void unboundedRangesCopyEverything() throws IOException {
        MemTable mem = new MemTable();
        mem.put(utf8("x"), utf8("1"));
        mem.put(utf8("y"), utf8("2"));
        assertThat(keys(SortedArrayIterator.copyOf(mem.iterator(), null, null))).containsExactly("x", "y");
        assertThat(keys(SortedArrayIterator.copyOf(new MemTable().iterator(), null, null))).isEmpty();
    }

    private static List<String> keys(SortedArrayIterator it) {
        List<String> keys = new ArrayList<>();
        for (it.seekToFirst(); it.isValid(); it.next()) {
            keys.add(Bytes.string(it.key()));
        }
        return keys;
    }
}
