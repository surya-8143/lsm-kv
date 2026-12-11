package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.Crc;

/**
 * The fixed 48-byte record at the end of every table, read first to find everything else.
 *
 * <pre>
 *   | bloomOff u64 | bloomLen u32 | indexOff u64 | indexLen u32 | entries u64 | version u32 | crc32c u32 | magic u64 |
 *   └──────────────────────────── 36 bytes covered by crc32c ────────────────────────────┘
 *   magic = 0x4C534D4B56303031 ("LSMKV001")
 * </pre>
 *
 * @param bloomOffset where the Bloom filter block starts
 * @param bloomLength the Bloom filter block's length; 0 when the table has no filter
 * @param indexOffset where the index block starts
 * @param indexLength the index block's length
 * @param entries the table's entry count
 * @param version the format version
 */
public record Footer(long bloomOffset, int bloomLength, long indexOffset, int indexLength, long entries, int version) {

    /** Encoded size. */
    public static final int SIZE = 48;

    /** "LSMKV001" in ASCII: identifies the file type. */
    public static final long MAGIC = 0x4C53_4D4B_5630_3031L;

    /** The only format version so far. */
    public static final int FORMAT_VERSION = 1;

    /** Returns the 48 encoded bytes. */
    public byte[] encode() {
        byte[] out = new byte[SIZE];
        Coding.putU64(out, 0, bloomOffset);
        Coding.putU32(out, 8, bloomLength);
        Coding.putU64(out, 12, indexOffset);
        Coding.putU32(out, 20, indexLength);
        Coding.putU64(out, 24, entries);
        Coding.putU32(out, 32, version);
        Coding.putU32(out, 36, Crc.crc32c(out, 0, 36));
        Coding.putU64(out, 40, MAGIC);
        return out;
    }

    /**
     * Decodes and verifies a footer.
     *
     * @throws CorruptionException if the magic, checksum, version or field ranges are wrong
     */
    public static Footer decode(byte[] bytes) throws CorruptionException {
        if (bytes.length != SIZE) {
            throw new CorruptionException("footer must be %d bytes, got %d".formatted(SIZE, bytes.length));
        }
        if (Coding.getU64(bytes, 40) != MAGIC) {
            throw new CorruptionException("bad magic number: not an LSM-KV table");
        }
        if (Coding.getU32(bytes, 36) != Crc.crc32c(bytes, 0, 36)) {
            throw new CorruptionException("footer checksum mismatch");
        }
        Footer footer = new Footer(Coding.getU64(bytes, 0), Coding.getU32(bytes, 8), Coding.getU64(bytes, 12),
                Coding.getU32(bytes, 20), Coding.getU64(bytes, 24), Coding.getU32(bytes, 32));
        if (footer.version != FORMAT_VERSION) {
            throw new CorruptionException("unsupported table format version " + footer.version);
        }
        if (footer.bloomOffset < 0 || footer.bloomLength < 0 || footer.indexOffset < 0 || footer.indexLength < 8
                || footer.entries < 0) {
            throw new CorruptionException("footer field out of range: " + footer);
        }
        return footer;
    }
}
