package io.github.surya_8143.lsmkv.util;

import java.util.zip.CRC32C;

/**
 * CRC-32C (Castagnoli) checksums, used on every on-disk record and block.
 *
 * <p>CRC-32C detects every error of up to 32 consecutive bits and every odd number of bit flips, and
 * catches other corruption with probability 1 - 2<sup>-32</sup>. The JDK implementation uses the
 * CPU's {@code crc32} instruction (SSE 4.2 / ARMv8), so it runs at several GB/s. Checksums are not
 * masked: the format puts the length before the payload, so a zero-filled region (checksum 0,
 * length 0) can't masquerade as a valid empty record, because the CRC-32C of four zero bytes is not 0.
 */
public final class Crc {

    private Crc() {}

    /** Returns the CRC-32C of {@code data[offset..offset+length)} as an int holding the 32 bits. */
    public static int crc32c(byte[] data, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    /** Returns the CRC-32C of all of {@code data}. */
    public static int crc32c(byte[] data) {
        return crc32c(data, 0, data.length);
    }
}
