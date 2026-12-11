package io.github.surya_8143.lsmkv.env;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;

/** A file opened for positional reads. Safe to use from many threads at once. */
public interface RandomReadFile extends Closeable {

    /**
     * Fills {@code dst} with the bytes starting at {@code position}.
     *
     * @throws io.github.surya_8143.lsmkv.CorruptionException if the file ends before {@code dst} is full
     */
    void read(long position, ByteBuffer dst) throws IOException;

    /** Returns the file's current size. */
    long size() throws IOException;
}
