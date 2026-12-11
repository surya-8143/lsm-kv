package io.github.surya_8143.lsmkv;

import java.util.Iterator;

/**
 * Iterates over the live entries of a key range in ascending unsigned key order. Returned by
 * {@link KvStore#scan}.
 *
 * <p>Always close it, preferably with try-with-resources: an open iterator holds on to the data it
 * reads. If reading fails, {@link #hasNext()} or {@link #next()} throws an
 * {@link java.io.UncheckedIOException} wrapping the {@link java.io.IOException}, since
 * {@link Iterator}'s methods can't throw checked exceptions. Not thread-safe.
 */
public interface KvIterator extends Iterator<KvEntry>, AutoCloseable {

    /** Releases the iterator's resources. Idempotent; afterwards {@link #hasNext()} returns false. */
    @Override
    void close();
}
