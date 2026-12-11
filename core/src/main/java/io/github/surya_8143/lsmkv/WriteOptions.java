package io.github.surya_8143.lsmkv;

/**
 * Per-write options.
 *
 * @param sync if true, the write is fsynced to disk before it is acknowledged, whatever the store's
 *     sync policy; if false ({@link #DEFAULT}), the store's sync policy decides
 */
public record WriteOptions(boolean sync) {

    /** Follow the store's sync policy. */
    public static final WriteOptions DEFAULT = new WriteOptions(false);

    /** Force an fsync for this write. */
    public static final WriteOptions SYNC = new WriteOptions(true);
}
