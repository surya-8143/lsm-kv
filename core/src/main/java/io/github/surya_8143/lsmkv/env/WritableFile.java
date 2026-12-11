package io.github.surya_8143.lsmkv.env;

import java.io.Closeable;
import java.io.IOException;

/**
 * A file opened for appending. Appends go straight to the operating system (there is no user-space
 * buffer), so after {@link #append} returns the data survives a process crash, but not a power loss
 * until {@link #sync} returns. One thread appends; {@link #sync} may be called from another thread.
 */
public interface WritableFile extends Closeable {

    /** Appends {@code length} bytes of {@code data} starting at {@code offset}. */
    void append(byte[] data, int offset, int length) throws IOException;

    /** Appends all of {@code data}. */
    default void append(byte[] data) throws IOException {
        append(data, 0, data.length);
    }

    /**
     * Forces appended data to stable storage ({@code fdatasync}; {@code FlushFileBuffers} on
     * Windows). Only after this returns does the data survive a power loss.
     */
    void sync() throws IOException;

    /** Returns the number of bytes appended so far. */
    long size();
}
