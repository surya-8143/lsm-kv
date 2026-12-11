package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class KvEntryTest {

    @Test
    void equalityComparesContents() {
        assertThat(new KvEntry(utf8("k"), utf8("v")))
                .isEqualTo(new KvEntry(utf8("k"), utf8("v")))
                .hasSameHashCodeAs(new KvEntry(utf8("k"), utf8("v")))
                .isNotEqualTo(new KvEntry(utf8("k"), utf8("w")));
    }

    @Test
    void toStringIsReadable() {
        assertThat(new KvEntry(utf8("k1"), new byte[] {0x00})).hasToString("\"k1\"=0x00");
    }

    @Test
    void rejectsNulls() {
        assertThatThrownBy(() -> new KvEntry(null, utf8("v"))).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new KvEntry(utf8("k"), null)).isInstanceOf(NullPointerException.class);
    }
}
