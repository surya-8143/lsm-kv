package io.github.surya_8143.lsmkv.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class VarIntTest {

    // value, expected encoded size. Values are unsigned; -1 is 2^32-1.
    @ParameterizedTest
    @CsvSource({
        "0, 1", "1, 1", "127, 1", "128, 2", "16383, 2", "16384, 3",
        "2147483647, 5", "-1, 5"
    })
    void intRoundTripsAtBoundaries(int value, int expectedSize) throws CorruptionException {
        assertThat(VarInt.intSize(value)).isEqualTo(expectedSize);
        byte[] encoded = encodeInt(value);
        assertThat(encoded).hasSize(expectedSize);
        ByteBuffer in = ByteBuffer.wrap(encoded);
        assertThat(VarInt.readInt(in)).isEqualTo(value);
        assertThat(in.hasRemaining()).isFalse();
    }

    // 2^32-1 = 4294967295, 2^63-1 = 9223372036854775807, 2^64-1 = -1 as a signed long.
    @ParameterizedTest
    @CsvSource({
        "0, 1", "1, 1", "127, 1", "128, 2", "16383, 2", "16384, 3",
        "2147483647, 5", "4294967295, 5", "9223372036854775807, 9", "-1, 10"
    })
    void longRoundTripsAtBoundaries(long value, int expectedSize) throws CorruptionException {
        assertThat(VarInt.longSize(value)).isEqualTo(expectedSize);
        byte[] encoded = encodeLong(value);
        assertThat(encoded).hasSize(expectedSize);
        ByteBuffer in = ByteBuffer.wrap(encoded);
        assertThat(VarInt.readLong(in)).isEqualTo(value);
        assertThat(in.hasRemaining()).isFalse();
    }

    @Test
    void usesLittleEndianGroupsOfSevenBitsWithContinuationFlag() {
        assertThat(encodeInt(0)).containsExactly(0x00);
        assertThat(encodeInt(127)).containsExactly(0x7F);
        assertThat(encodeInt(128)).containsExactly(0x80, 0x01);
        assertThat(encodeInt(300)).containsExactly(0xAC, 0x02);
        assertThat(encodeInt(16384)).containsExactly(0x80, 0x80, 0x01);
        assertThat(encodeInt(-1)).containsExactly(0xFF, 0xFF, 0xFF, 0xFF, 0x0F);
        assertThat(encodeLong(-1L)).containsExactly(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01);
    }

    @Test
    void readsSeveralValuesBackToBack() throws CorruptionException {
        ByteBuffer buf = ByteBuffer.allocate(32);
        VarInt.writeInt(buf, 5);
        VarInt.writeLong(buf, 1L << 40);
        VarInt.writeInt(buf, 128);
        buf.flip();
        assertThat(VarInt.readInt(buf)).isEqualTo(5);
        assertThat(VarInt.readLong(buf)).isEqualTo(1L << 40);
        assertThat(VarInt.readInt(buf)).isEqualTo(128);
        assertThat(buf.hasRemaining()).isFalse();
    }

    @Test
    void aLongReaderAcceptsAnIntEncoding() throws CorruptionException {
        assertThat(VarInt.readLong(ByteBuffer.wrap(encodeInt(-1)))).isEqualTo(4294967295L);
    }

    @Test
    void acceptsNonMinimalEncodingsWithinTheLengthLimit() throws CorruptionException {
        // Our writer never produces these, but they are well-formed LEB128 (protobuf accepts them too).
        assertThat(VarInt.readInt(ByteBuffer.wrap(bytes(0x80, 0x00)))).isZero();
        assertThat(VarInt.readLong(ByteBuffer.wrap(bytes(0x81, 0x80, 0x00)))).isEqualTo(1L);
    }

    @Test
    void rejectsEmptyInput() {
        assertThatThrownBy(() -> VarInt.readInt(ByteBuffer.allocate(0)))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("truncated");
        assertThatThrownBy(() -> VarInt.readLong(ByteBuffer.allocate(0)))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("truncated");
    }

    @Test
    void rejectsEveryTruncationOfAMultiByteValue() {
        byte[] intEncoding = encodeInt(-1);
        for (int len = 1; len < intEncoding.length; len++) {
            ByteBuffer cut = ByteBuffer.wrap(Arrays.copyOf(intEncoding, len));
            assertThatThrownBy(() -> VarInt.readInt(cut))
                    .as("int cut to %d bytes", len)
                    .isInstanceOf(CorruptionException.class).hasMessageContaining("truncated");
        }
        byte[] longEncoding = encodeLong(-1L);
        for (int len = 1; len < longEncoding.length; len++) {
            ByteBuffer cut = ByteBuffer.wrap(Arrays.copyOf(longEncoding, len));
            assertThatThrownBy(() -> VarInt.readLong(cut))
                    .as("long cut to %d bytes", len)
                    .isInstanceOf(CorruptionException.class).hasMessageContaining("truncated");
        }
    }

    @Test
    void rejectsIntsLongerThanFiveBytes() {
        ByteBuffer sixBytes = ByteBuffer.wrap(bytes(0x80, 0x80, 0x80, 0x80, 0x80, 0x01));
        assertThatThrownBy(() -> VarInt.readInt(sixBytes))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("longer than 5 bytes");
    }

    @Test
    void rejectsIntsThatOverflowThirtyTwoBits() {
        // The 5th byte may only carry bits 28-31 (values 0x00-0x0F).
        ByteBuffer overflow = ByteBuffer.wrap(bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x1F));
        assertThatThrownBy(() -> VarInt.readInt(overflow))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("overflows 32 bits");
    }

    @Test
    void rejectsLongsLongerThanTenBytes() {
        ByteBuffer elevenBytes = ByteBuffer.wrap(
                bytes(0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01));
        assertThatThrownBy(() -> VarInt.readLong(elevenBytes))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("longer than 10 bytes");
    }

    @Test
    void rejectsLongsThatOverflowSixtyFourBits() {
        // The 10th byte may only carry bit 63 (values 0x00-0x01).
        ByteBuffer overflow = ByteBuffer.wrap(bytes(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02));
        assertThatThrownBy(() -> VarInt.readLong(overflow))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("overflows 64 bits");
    }

    @Property
    void anyIntRoundTrips(@ForAll int value) throws CorruptionException {
        byte[] encoded = encodeInt(value);
        assertThat(encoded).hasSize(VarInt.intSize(value));
        assertThat(VarInt.readInt(ByteBuffer.wrap(encoded))).isEqualTo(value);
    }

    @Property
    void anyLongRoundTrips(@ForAll long value) throws CorruptionException {
        byte[] encoded = encodeLong(value);
        assertThat(encoded).hasSize(VarInt.longSize(value));
        assertThat(VarInt.readLong(ByteBuffer.wrap(encoded))).isEqualTo(value);
    }

    private static byte[] encodeInt(int value) {
        ByteBuffer buf = ByteBuffer.allocate(VarInt.MAX_INT_BYTES);
        VarInt.writeInt(buf, value);
        return Arrays.copyOf(buf.array(), buf.position());
    }

    private static byte[] encodeLong(long value) {
        ByteBuffer buf = ByteBuffer.allocate(VarInt.MAX_LONG_BYTES);
        VarInt.writeLong(buf, value);
        return Arrays.copyOf(buf.array(), buf.position());
    }

    private static byte[] bytes(int... values) {
        byte[] out = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }
}
