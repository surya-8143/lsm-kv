package io.github.surya_8143.lsmkv.memtable;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import org.junit.jupiter.api.Test;

class ValueTest {

    @Test
    void putHoldsItsBytes() {
        Value v = Value.put(utf8("hello"));
        assertThat(v.tombstone()).isFalse();
        assertThat(v.bytes()).isEqualTo(utf8("hello"));
    }

    @Test
    void anEmptyPutIsNotATombstone() {
        Value v = Value.put(Bytes.EMPTY);
        assertThat(v.tombstone()).isFalse();
        assertThat(v).isNotEqualTo(Value.TOMBSTONE);
    }

    @Test
    void tombstoneCarriesNoBytes() {
        assertThat(Value.TOMBSTONE.tombstone()).isTrue();
        assertThat(Value.TOMBSTONE.bytes()).isEmpty();
        assertThatThrownBy(() -> new Value(utf8("x"), true)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsNullBytes() {
        assertThatThrownBy(() -> Value.put(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void equalityComparesContents() {
        assertThat(Value.put(utf8("a"))).isEqualTo(Value.put(utf8("a")))
                .hasSameHashCodeAs(Value.put(utf8("a")))
                .isNotEqualTo(Value.put(utf8("b")));
        assertThat(new Value(Bytes.EMPTY, true)).isEqualTo(Value.TOMBSTONE);
    }

    @Test
    void toStringIsReadable() {
        assertThat(Value.put(utf8("v1"))).hasToString("PUT(\"v1\")");
        assertThat(Value.TOMBSTONE).hasToString("TOMBSTONE");
    }
}
