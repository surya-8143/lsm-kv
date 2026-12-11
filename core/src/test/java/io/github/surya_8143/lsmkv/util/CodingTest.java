package io.github.surya_8143.lsmkv.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CodingTest {

    // Unsigned 32-bit values; -1 is 2^32-1.
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 127, 128, 16383, 16384, Integer.MAX_VALUE, -1})
    void u32RoundTripsAtBoundaries(int value) {
        byte[] buf = new byte[4];
        Coding.putU32(buf, 0, value);
        assertThat(Coding.getU32(buf, 0)).isEqualTo(value);
    }

    // Unsigned 64-bit values; -1 is 2^64-1.
    @ParameterizedTest
    @ValueSource(longs = {0, 1, 127, 128, 16383, 16384, Integer.MAX_VALUE, 0xFFFF_FFFFL, Long.MAX_VALUE, -1})
    void u64RoundTripsAtBoundaries(long value) {
        byte[] buf = new byte[8];
        Coding.putU64(buf, 0, value);
        assertThat(Coding.getU64(buf, 0)).isEqualTo(value);
    }

    @Test
    void writesMostSignificantByteFirst() {
        byte[] u32 = new byte[4];
        Coding.putU32(u32, 0, 0x01020304);
        assertThat(u32).containsExactly(0x01, 0x02, 0x03, 0x04);

        byte[] u64 = new byte[8];
        Coding.putU64(u64, 0, 0x0102030405060708L);
        assertThat(u64).containsExactly(0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08);
    }

    @Test
    void writesAtAnOffsetWithoutTouchingNeighbours() {
        byte[] buf = {(byte) 0xEE, 0, 0, 0, 0, (byte) 0xEE};
        Coding.putU32(buf, 1, 0xCAFEBABE);
        assertThat(buf).containsExactly(0xEE, 0xCA, 0xFE, 0xBA, 0xBE, 0xEE);
        assertThat(Coding.getU32(buf, 1)).isEqualTo(0xCAFEBABE);
    }

    @Test
    void outOfBoundsAccessFailsBeforeWritingAnything() {
        byte[] buf = new byte[6];
        assertThatThrownBy(() -> Coding.putU32(buf, 3, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> Coding.putU64(buf, 0, -1L)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(buf).containsOnly(0);
        assertThatThrownBy(() -> Coding.getU32(buf, 3)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> Coding.getU64(buf, -1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Property
    void anyU32RoundTripsAtAnyOffset(@ForAll int value, @ForAll("offsets") int offset) {
        byte[] buf = new byte[offset + 4];
        Coding.putU32(buf, offset, value);
        assertThat(Coding.getU32(buf, offset)).isEqualTo(value);
    }

    @Property
    void anyU64RoundTripsAtAnyOffset(@ForAll long value, @ForAll("offsets") int offset) {
        byte[] buf = new byte[offset + 8];
        Coding.putU64(buf, offset, value);
        assertThat(Coding.getU64(buf, offset)).isEqualTo(value);
    }

    @Provide
    Arbitrary<Integer> offsets() {
        return Arbitraries.integers().between(0, 16);
    }
}
