package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class WriteBatchTest {

    @Test
    void startsEmpty() {
        WriteBatch batch = new WriteBatch();
        assertThat(batch.isEmpty()).isTrue();
        assertThat(batch.count()).isZero();
        assertThat(batch.approximateSize()).as("just the u32 count header").isEqualTo(4);
        assertThat(ops(batch)).isEmpty();
    }

    @Test
    void replaysOperationsInOrder() {
        WriteBatch batch = new WriteBatch()
                .put(utf8("k"), utf8("v1"))
                .delete(utf8("k"))
                .put(utf8("a"), Bytes.EMPTY);
        assertThat(batch.count()).isEqualTo(3);
        assertThat(ops(batch)).containsExactly("put \"k\"=\"v1\"", "delete \"k\"", "put \"a\"=\"\"");
    }

    @Test
    void copiesItsInputs() {
        byte[] key = utf8("k");
        byte[] value = utf8("v");
        WriteBatch batch = new WriteBatch().put(key, value).delete(key);
        key[0] = 'x';
        value[0] = 'y';
        assertThat(ops(batch)).containsExactly("put \"k\"=\"v\"", "delete \"k\"");
    }

    @Test
    void rejectsNulls() {
        WriteBatch batch = new WriteBatch();
        assertThatThrownBy(() -> batch.put(null, utf8("v"))).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> batch.put(utf8("k"), null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> batch.delete(null)).isInstanceOf(NullPointerException.class);
        assertThat(batch.isEmpty()).isTrue();
    }

    @Test
    void approximateSizeIsTheEncodedSize() {
        // count u32, then per op: type u8, keyLen varint, key, and for puts valLen varint, value.
        WriteBatch batch = new WriteBatch()
                .put(new byte[3], new byte[200])  // 1 + 1 + 3 + 2 + 200
                .delete(new byte[130]);           // 1 + 2 + 130
        assertThat(batch.approximateSize()).isEqualTo(4 + (1 + 1 + 3 + 2 + 200) + (1 + 2 + 130));
    }

    @Test
    void clearEmptiesTheBatch() {
        WriteBatch batch = new WriteBatch().put(utf8("k"), utf8("v"));
        batch.clear();
        assertThat(batch.isEmpty()).isTrue();
        assertThat(batch.approximateSize()).isEqualTo(4);
        assertThat(ops(batch)).isEmpty();
    }

    private static List<String> ops(WriteBatch batch) {
        List<String> out = new ArrayList<>();
        batch.forEach(new WriteBatch.Handler() {
            @Override
            public void put(byte[] key, byte[] value) {
                out.add("put " + Bytes.describe(key) + "=" + Bytes.describe(value));
            }

            @Override
            public void delete(byte[] key) {
                out.add("delete " + Bytes.describe(key));
            }
        });
        return out;
    }
}
