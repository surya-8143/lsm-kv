package io.github.surya_8143.lsmkv.iterator;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Turns an {@link InternalIterator} into the user-facing {@link KvIterator} for one key range:
 * positions the source at the start bound, stops at the end bound, and hides tombstones.
 *
 * <p>The range is {@code [startInclusive, endExclusive)}; a {@code null} bound is unbounded. Each
 * returned {@link KvEntry} holds copies, so callers can't corrupt the store by modifying them.
 *
 * <p>The source advances lazily: {@code next()} returns the current entry and the move happens in the
 * following {@code hasNext()}. So an I/O error while advancing never loses an entry that was already
 * read; it surfaces as an {@link UncheckedIOException} from {@code hasNext()}, and every later call
 * throws it again. Closing this iterator closes the source.
 */
public final class RangeIterator implements KvIterator {

    private final InternalIterator source;
    private final byte[] endExclusive;
    private boolean advancePending;
    private boolean closed;
    private UncheckedIOException failure;

    /**
     * Creates an iterator over {@code [startInclusive, endExclusive)} of {@code source} and positions
     * it on the first live entry. Takes ownership of {@code source}: it is closed if this constructor
     * throws, and otherwise when this iterator is closed.
     *
     * @throws IOException if positioning the source fails
     */
    public RangeIterator(InternalIterator source, byte[] startInclusive, byte[] endExclusive)
            throws IOException {
        this.source = Objects.requireNonNull(source, "source");
        this.endExclusive = endExclusive == null ? null : endExclusive.clone();
        try {
            if (startInclusive == null) {
                source.seekToFirst();
            } else {
                source.seek(startInclusive);
            }
            skipTombstones();
        } catch (IOException | RuntimeException e) {
            source.close();
            throw e;
        }
    }

    @Override
    public boolean hasNext() {
        if (failure != null) {
            throw failure;
        }
        if (closed) {
            return false;
        }
        if (advancePending) {
            advancePending = false;
            try {
                source.next();
                skipTombstones();
            } catch (IOException e) {
                failure = new UncheckedIOException(e);
                throw failure;
            }
        }
        return source.isValid() && beforeEnd(source.key());
    }

    @Override
    public KvEntry next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        KvEntry entry = new KvEntry(source.key().clone(), source.value().bytes().clone());
        advancePending = true;
        return entry;
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            source.close();
        }
    }

    private void skipTombstones() throws IOException {
        while (source.isValid() && beforeEnd(source.key()) && source.value().tombstone()) {
            source.next();
        }
    }

    private boolean beforeEnd(byte[] key) {
        return endExclusive == null || Bytes.compare(key, endExclusive) < 0;
    }
}
