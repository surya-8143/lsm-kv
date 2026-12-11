package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.memtable.MemTable;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Everything a read needs, captured together: the active memtable, the immutable memtable waiting to
 * be flushed (or {@code null}), and the table {@link Version}. Reference counted, with one reference
 * for the store while it is current.
 *
 * <p>A read pins the current super version once, by taking a reference under a tiny lock, and then
 * works without any lock: a flush or compaction that installs a new super version releases the
 * store's reference to the old one, but the old one, and the tables of its version, live on until
 * the last reader releases it. The lock matters: without it a reader could load the pointer, the
 * store could release the old super version (dropping it to zero), and only then would the reader
 * add its reference, to an already-freed version.
 */
public final class SuperVersion {

    private final MemTable mem;
    private final MemTable imm;
    private final Version version;
    private final AtomicInteger refs = new AtomicInteger(1);

    /**
     * Creates a super version with one reference. Takes over one reference on {@code version}, which
     * it releases when its own count reaches zero.
     */
    public SuperVersion(MemTable mem, MemTable imm, Version version) {
        this.mem = mem;
        this.imm = imm;
        this.version = version;
    }

    /** Returns the active memtable. */
    public MemTable mem() {
        return mem;
    }

    /** Returns the immutable memtable being flushed, or {@code null}. */
    public MemTable imm() {
        return imm;
    }

    /** Returns the table version. */
    public Version version() {
        return version;
    }

    /** Adds a reference; callers must hold the store's super version lock. */
    public void ref() {
        while (true) {
            int current = refs.get();
            if (current <= 0) {
                throw new IllegalStateException("super version already released");
            }
            if (refs.compareAndSet(current, current + 1)) {
                return;
            }
        }
    }

    /** Releases a reference; the last one releases the version. */
    public void unref() {
        int remaining = refs.decrementAndGet();
        if (remaining < 0) {
            throw new IllegalStateException("super version released more often than referenced");
        }
        if (remaining == 0) {
            version.unref();
        }
    }
}
