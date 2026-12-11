package io.github.surya_8143.lsmkv.memtable;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class MemTableTest {

    @Test
    void startsEmpty() {
        MemTable mem = new MemTable();
        assertThat(mem.isEmpty()).isTrue();
        assertThat(mem.size()).isZero();
        assertThat(mem.approximateBytes()).isZero();
        assertThat(mem.get(utf8("k"))).isNull();
    }

    @Test
    void getReturnsTheLatestPut() {
        MemTable mem = new MemTable();
        mem.put(utf8("k"), utf8("v1"));
        mem.put(utf8("k"), utf8("v2"));
        assertThat(mem.get(utf8("k"))).isEqualTo(Value.put(utf8("v2")));
        assertThat(mem.size()).isEqualTo(1);
    }

    @Test
    void deleteStoresATombstoneEvenForAnAbsentKey() {
        // null means "this memtable knows nothing about the key"; a tombstone means "deleted".
        // The difference matters once older data lives on disk below the memtable.
        MemTable mem = new MemTable();
        mem.delete(utf8("never-written"));
        assertThat(mem.get(utf8("never-written"))).isEqualTo(Value.TOMBSTONE);
        assertThat(mem.size()).isEqualTo(1);
    }

    @Test
    void putAfterDeleteRevivesTheKey() {
        MemTable mem = new MemTable();
        mem.put(utf8("k"), utf8("v1"));
        mem.delete(utf8("k"));
        assertThat(mem.get(utf8("k"))).isEqualTo(Value.TOMBSTONE);
        mem.put(utf8("k"), utf8("v2"));
        assertThat(mem.get(utf8("k"))).isEqualTo(Value.put(utf8("v2")));
    }

    @Test
    void approximateBytesGrowsWithContent() {
        MemTable mem = new MemTable();
        mem.put(utf8("a"), new byte[100]);
        long afterOne = mem.approximateBytes();
        assertThat(afterOne).isGreaterThan(101);
        mem.put(utf8("b"), new byte[100]);
        assertThat(mem.approximateBytes()).isGreaterThan(afterOne + 101);
    }
}
