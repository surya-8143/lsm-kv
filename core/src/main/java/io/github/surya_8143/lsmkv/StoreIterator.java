package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.iterator.RangeIterator;
import io.github.surya_8143.lsmkv.version.SuperVersion;
import java.lang.System.Logger.Level;
import java.lang.ref.Cleaner;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The iterator {@link LsmStore#scan} returns: reads tables lazily while holding a reference on the
 * {@link SuperVersion} it started from, so the tables it reads stay open (and their files on disk)
 * even if a flush or compaction replaces them meanwhile. Closing it releases the reference.
 *
 * <p>An iterator that is never closed would pin its tables forever. A {@link Cleaner} notices when
 * one becomes unreachable without being closed: it logs a warning, counts it in
 * {@link Stats#leakedIterators()}, and releases the reference. That is a safety net for buggy
 * callers, not a substitute for closing: it runs only after a garbage collection. Tests don't rely on
 * it: they check that {@link #openCount()} is back where it started after each test, which catches
 * an unclosed iterator deterministically.
 */
final class StoreIterator implements KvIterator {

    private static final System.Logger LOG = System.getLogger(StoreIterator.class.getName());
    private static final Cleaner CLEANER = Cleaner.create();
    private static final AtomicLong OPEN = new AtomicLong();

    private final RangeIterator range;
    private final Pin pin;
    private final Cleaner.Cleanable cleanable;
    private boolean closed;

    /** Takes ownership of {@code range} and of one reference on {@code sv}. */
    StoreIterator(RangeIterator range, SuperVersion sv, Stats stats) {
        this.range = range;
        this.pin = new Pin(sv, stats);
        this.cleanable = CLEANER.register(this, pin);
        OPEN.incrementAndGet();
    }

    /** Returns how many iterators, across all stores in this JVM, have not been closed or cleaned yet. */
    static long openCount() {
        return OPEN.get();
    }

    @Override
    public boolean hasNext() {
        return !closed && range.hasNext();
    }

    @Override
    public KvEntry next() {
        if (closed) {
            throw new java.util.NoSuchElementException("iterator is closed");
        }
        return range.next();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        range.close();
        pin.closedByCaller = true;
        cleanable.clean();
    }

    /**
     * The reference to release. Must not refer to the iterator, or the iterator could never become
     * unreachable.
     */
    private static final class Pin implements Runnable {
        private final SuperVersion sv;
        private final Stats stats;
        boolean closedByCaller;

        Pin(SuperVersion sv, Stats stats) {
            this.sv = sv;
            this.stats = stats;
        }

        /** Runs once: from {@link #close()}, or from the cleaner thread if the iterator leaked. */
        @Override
        public void run() {
            if (!closedByCaller) {
                stats.recordLeakedIterator();
                LOG.log(Level.WARNING, "a scan iterator was never closed; its tables stayed open until it was garbage collected");
            }
            sv.unref();
            OPEN.decrementAndGet();
        }
    }
}
