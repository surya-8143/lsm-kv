package io.github.surya_8143.lsmkv.env;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;

/** A file read once from start to end, such as a log being replayed. Not thread-safe. */
public interface SequentialFile extends Closeable {

    /**
     * Reads up to {@code dst.remaining()} bytes into {@code dst}.
     *
     * @return the number of bytes read, or -1 at the end of the file
     */
    int read(ByteBuffer dst) throws IOException;
}
