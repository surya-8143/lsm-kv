package io.github.surya_8143.lsmkv.util;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CrcTest {

    @Test
    void matchesTheStandardCrc32cCheckValue() {
        // The published check value for CRC-32C (Castagnoli) over the ASCII string "123456789".
        assertThat(Crc.crc32c(utf8("123456789"))).isEqualTo(0xE306_9283);
    }

    @Test
    void coversOnlyTheGivenRange() {
        byte[] data = utf8("xx123456789yy");
        assertThat(Crc.crc32c(data, 2, 9)).isEqualTo(0xE306_9283);
    }

    @Test
    void zeroBytesDoNotChecksumToZero() {
        // A zero-filled region (crc 0, length 0) must never look like a valid empty record.
        assertThat(Crc.crc32c(new byte[4])).isNotZero();
    }
}
