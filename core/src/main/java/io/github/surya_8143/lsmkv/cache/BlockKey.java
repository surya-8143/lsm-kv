package io.github.surya_8143.lsmkv.cache;

/**
 * Identifies a cached data block: the table's file number and the block's offset in it. File numbers
 * are never reused, so a cached block can never be mistaken for one of a newer table; blocks of
 * deleted tables simply age out.
 *
 * @param fileNumber the table's file number
 * @param offset the block's offset within the table
 */
public record BlockKey(long fileNumber, long offset) {

    /**
     * Mixes both fields well (offsets are multiples of the block size, so their low bits are poor), so
     * keys spread evenly over the shards of a {@link ShardedLruCache}.
     */
    @Override
    public int hashCode() {
        long h = fileNumber * 0x9E37_79B9_7F4A_7C15L + offset;
        h ^= h >>> 33;
        h *= 0xff51_afd7_ed55_8ccdL;
        h ^= h >>> 33;
        return (int) h;
    }
}
