package io.github.surya_8143.lsmkv.iterator;

import io.github.surya_8143.lsmkv.memtable.Value;
import java.io.IOException;

/**
 * A cursor over sorted entries, the iterator every internal source implements (memtables, tables,
 * levels, and the merge of all of them). Modelled on LevelDB's {@code Iterator}.
 *
 * <p>A cursor is either positioned on an entry ({@link #isValid()} is true) or not. It starts
 * unpositioned; {@link #seekToFirst()} or {@link #seek} position it, and {@link #next()} moves to the
 * following key. Unlike {@link java.util.Iterator}, reading the current entry does not move the
 * cursor, which makes merging several sources simple: look at every source's key, then advance only
 * the ones you consumed.
 *
 * <p>Entries come in strictly increasing unsigned key order. Values may be tombstones; it is the
 * caller's job to hide them from users. Returned arrays are owned by the source and must not be
 * modified. Movement can read from disk, so it may throw {@link IOException}. Implementations are not
 * thread-safe.
 */
public interface InternalIterator extends AutoCloseable {

    /** Returns whether the cursor is positioned on an entry. */
    boolean isValid();

    /** Positions the cursor on the first entry, or makes it invalid if there are none. */
    void seekToFirst() throws IOException;

    /** Positions the cursor on the first entry whose key is {@code >= target}, or makes it invalid. */
    void seek(byte[] target) throws IOException;

    /**
     * Moves to the next entry, or makes the cursor invalid after the last one.
     *
     * @throws IllegalStateException if the cursor is not valid
     */
    void next() throws IOException;

    /**
     * Returns the current key.
     *
     * @throws IllegalStateException if the cursor is not valid
     */
    byte[] key();

    /**
     * Returns the current value, which may be a tombstone.
     *
     * @throws IllegalStateException if the cursor is not valid
     */
    Value value();

    /** Releases resources held by the cursor. Idempotent; does not throw checked exceptions. */
    @Override
    void close();
}
