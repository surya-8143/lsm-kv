package io.github.surya_8143.lsmkv.util;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class BytesTest {

    @Test
    void comparesBytesAsUnsigned() {
        // Signed comparison would put 0x80 (-128) before 0x7F (127).
        assertThat(Bytes.compare(new byte[] {0x7F}, new byte[] {(byte) 0x80})).isNegative();
        assertThat(Bytes.compare(new byte[] {(byte) 0xFF}, new byte[] {0x00})).isPositive();
    }

    @Test
    void aPrefixSortsBeforeItsExtensions() {
        assertThat(Bytes.compare(utf8("k1"), utf8("k10"))).isNegative();
        assertThat(Bytes.compare(utf8("k10"), utf8("k2"))).isNegative();
        assertThat(Bytes.compare(Bytes.EMPTY, new byte[] {0x00})).isNegative();
    }

    @Test
    void equalContentsCompareAsZero() {
        assertThat(Bytes.compare(utf8("abc"), utf8("abc"))).isZero();
        assertThat(Bytes.compare(Bytes.EMPTY, new byte[0])).isZero();
    }

    @Test
    void comparatorSortsLexicographicallyUnsigned() {
        List<byte[]> keys = new ArrayList<>(List.of(
                new byte[] {(byte) 0x80}, utf8("k2"), utf8("k10"), Bytes.EMPTY, utf8("k1"), new byte[] {0x00}));
        keys.sort(Bytes.COMPARATOR);
        assertThat(keys).extracting(Bytes::hex)
                .containsExactly("", "00", "6b31", "6b3130", "6b32", "80");
    }

    @Test
    void hexRendersTwoLowercaseDigitsPerByte() {
        assertThat(Bytes.hex(new byte[] {0x00, 0x0F, (byte) 0xAB, (byte) 0xFF})).isEqualTo("000fabff");
        assertThat(Bytes.hex(Bytes.EMPTY)).isEmpty();
    }

    @Test
    void utf8RoundTrips() {
        String text = "héllo ✓ 日本";
        assertThat(Bytes.string(utf8(text))).isEqualTo(text);
    }

    @Test
    void describeQuotesPrintableAsciiAndHexEncodesEverythingElse() {
        assertThat(Bytes.describe(utf8("k001"))).isEqualTo("\"k001\"");
        assertThat(Bytes.describe(new byte[] {0x00, 0x01})).isEqualTo("0x0001");
        assertThat(Bytes.describe(utf8("a\"b"))).isEqualTo("0x612262");
        assertThat(Bytes.describe(Bytes.EMPTY)).isEqualTo("\"\"");
    }
}
