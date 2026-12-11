package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

class WriteBatchCodingTest {

    @Test
    void encodesTheDocumentedLayout() {
        // | count u32 | type u8 (1 PUT, 2 DEL) | keyLen varint | key | (PUT: valLen varint | value) |
        byte[] encoded = new WriteBatch().put(utf8("k"), utf8("v")).delete(utf8("ab")).encode();
        assertThat(encoded).containsExactly(
                0, 0, 0, 2,
                1, 1, 'k', 1, 'v',
                2, 2, 'a', 'b');
    }

    @Test
    void anEmptyBatchIsJustTheCount() throws CorruptionException {
        WriteBatch empty = new WriteBatch();
        assertThat(empty.encode()).containsExactly(0, 0, 0, 0);
        assertThat(WriteBatch.decode(empty.encode()).isEmpty()).isTrue();
    }

    @Test
    void encodedLengthEqualsApproximateSize() {
        WriteBatch batch = new WriteBatch().put(new byte[200], new byte[300]).delete(new byte[130]);
        assertThat((long) batch.encode().length).isEqualTo(batch.approximateSize());
    }

    @Test
    void rejectsEveryTruncation() {
        byte[] encoded = new WriteBatch().put(utf8("key"), utf8("value")).delete(utf8("gone")).encode();
        for (int len = 0; len < encoded.length; len++) {
            byte[] cut = Arrays.copyOf(encoded, len);
            assertThatThrownBy(() -> WriteBatch.decode(cut)).as("cut to %d bytes", len)
                    .isInstanceOf(CorruptionException.class);
        }
    }

    @Test
    void rejectsTrailingBytes() {
        byte[] encoded = new WriteBatch().put(utf8("k"), utf8("v")).encode();
        assertThatThrownBy(() -> WriteBatch.decode(Arrays.copyOf(encoded, encoded.length + 1)))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("trailing");
    }

    @Test
    void rejectsAnUnknownOperationType() {
        byte[] encoded = new WriteBatch().put(utf8("k"), utf8("v")).encode();
        encoded[4] = 3;
        assertThatThrownBy(() -> WriteBatch.decode(encoded))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("type 3");
    }

    @Test
    void rejectsACountLargerThanTheOperations() {
        byte[] encoded = new WriteBatch().put(utf8("k"), utf8("v")).encode();
        encoded[3] = 2;
        assertThatThrownBy(() -> WriteBatch.decode(encoded)).isInstanceOf(CorruptionException.class);
    }

    @Test
    void rejectsALengthPointingPastTheEnd() {
        byte[] encoded = new WriteBatch().put(utf8("k"), utf8("v")).encode();
        encoded[5] = 100;
        assertThatThrownBy(() -> WriteBatch.decode(encoded)).isInstanceOf(CorruptionException.class);
    }

    @Test
    void appendConcatenatesOperations() {
        WriteBatch first = new WriteBatch().put(utf8("a"), utf8("1"));
        WriteBatch second = new WriteBatch().delete(utf8("a")).put(utf8("b"), utf8("2"));
        long expectedSize = first.approximateSize() + second.approximateSize() - 4;

        first.append(second);

        assertThat(ops(first)).containsExactly("put \"a\"=\"1\"", "delete \"a\"", "put \"b\"=\"2\"");
        assertThat(first.count()).isEqualTo(3);
        assertThat(first.approximateSize()).isEqualTo(expectedSize);
        assertThat(ops(second)).as("the appended batch is unchanged").hasSize(2);
    }

    @Property
    void anyBatchRoundTrips(@ForAll("batches") WriteBatch batch) throws CorruptionException {
        byte[] encoded = batch.encode();
        assertThat((long) encoded.length).isEqualTo(batch.approximateSize());
        WriteBatch decoded = WriteBatch.decode(encoded);
        assertThat(ops(decoded)).containsExactlyElementsOf(ops(batch));
        assertThat(decoded.approximateSize()).isEqualTo(batch.approximateSize());
    }

    @Provide
    Arbitrary<WriteBatch> batches() {
        Arbitrary<byte[]> keys = Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(200);
        Arbitrary<byte[]> values = Arbitraries.bytes().array(byte[].class).ofMaxSize(300);
        Arbitrary<byte[][]> op = Arbitraries.oneOf(
                keys.map(k -> new byte[][] {k}),
                Combinators.combine(keys, values).as((k, v) -> new byte[][] {k, v}));
        return op.list().ofMaxSize(20).map(list -> {
            WriteBatch batch = new WriteBatch();
            for (byte[][] o : list) {
                if (o.length == 1) {
                    batch.delete(o[0]);
                } else {
                    batch.put(o[0], o[1]);
                }
            }
            return batch;
        });
    }

    static List<String> ops(WriteBatch batch) {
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
