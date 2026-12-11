package io.github.surya_8143.lsmkv.util;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.util.Arrays;

/**
 * The checksummed record framing shared by the write-ahead log, the MANIFEST and the Raft files.
 *
 * <pre>
 *   | crc32c u32 | length u32 | payload (length bytes) |
 *                └──────── covered by crc32c ────────┘
 * </pre>
 *
 * <p>Both integers are big-endian. The checksum covers the length field as well as the payload, so a
 * flipped bit in the length is caught too. Payloads are limited to {@value #MAX_PAYLOAD_BYTES} bytes,
 * so a corrupt length can never make a reader allocate gigabytes.
 */
public final class FramedRecord {

    /** Size of the {@code crc32c | length} header. */
    public static final int HEADER_BYTES = 8;

    /** Largest allowed payload: 64 MiB. */
    public static final int MAX_PAYLOAD_BYTES = 64 * 1024 * 1024;

    private FramedRecord() {}

    /**
     * Returns header plus payload.
     *
     * @throws IllegalArgumentException if the payload exceeds {@link #MAX_PAYLOAD_BYTES}
     */
    public static byte[] encode(byte[] payload) {
        if (payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException(
                    "record payload is %d bytes; the limit is %d".formatted(payload.length, MAX_PAYLOAD_BYTES));
        }
        byte[] frame = new byte[HEADER_BYTES + payload.length];
        Coding.putU32(frame, 4, payload.length);
        System.arraycopy(payload, 0, frame, HEADER_BYTES, payload.length);
        Coding.putU32(frame, 0, Crc.crc32c(frame, 4, frame.length - 4));
        return frame;
    }

    /**
     * Decodes a buffer that must hold exactly one frame.
     *
     * @throws CorruptionException if the buffer is truncated, has trailing bytes or fails its checksum
     */
    public static byte[] decode(byte[] frame) throws CorruptionException {
        if (frame.length < HEADER_BYTES) {
            throw new CorruptionException("record is %d bytes, shorter than its header".formatted(frame.length));
        }
        long length = Integer.toUnsignedLong(Coding.getU32(frame, 4));
        if (length > MAX_PAYLOAD_BYTES) {
            throw new CorruptionException("record length %d exceeds the limit".formatted(length));
        }
        long expected = HEADER_BYTES + length;
        if (frame.length < expected) {
            throw new CorruptionException("record truncated: %d of %d bytes".formatted(frame.length, expected));
        }
        if (frame.length > expected) {
            throw new CorruptionException("%d trailing bytes after the record".formatted(frame.length - expected));
        }
        if (!checksumMatches(frame, 0, (int) length)) {
            throw new CorruptionException("record checksum mismatch");
        }
        return Arrays.copyOfRange(frame, HEADER_BYTES, frame.length);
    }

    /**
     * Returns whether a complete frame with a matching checksum starts at {@code buf[offset]} and ends
     * at or before {@code limit}. Used to tell a torn tail from real corruption.
     */
    public static boolean isValidAt(byte[] buf, int offset, int limit) {
        if (limit - offset < HEADER_BYTES) {
            return false;
        }
        long length = Integer.toUnsignedLong(Coding.getU32(buf, offset + 4));
        return length <= MAX_PAYLOAD_BYTES
                && offset + HEADER_BYTES + length <= limit
                && checksumMatches(buf, offset, (int) length);
    }

    /** Returns whether the frame at {@code buf[offset]} with payload {@code length} has a correct checksum. */
    public static boolean checksumMatches(byte[] buf, int offset, int length) {
        return Coding.getU32(buf, offset) == Crc.crc32c(buf, offset + 4, 4 + length);
    }
}
