package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.sstable.TableReader;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One open table, shared by every {@link Version} that contains it and reference counted.
 *
 * <p>Each version that lists the table holds one reference. When the last one is released the
 * reader is closed and, only if a {@link VersionEdit} removed the table ({@link #markObsolete()}),
 * the file is deleted. A reader that pinned an old version therefore keeps reading a compacted-away
 * table until it lets go. On Windows a file that is still open can't be deleted, so this ordering is
 * required, not just tidy. At shutdown every count reaches zero but nothing is obsolete, so nothing
 * is deleted.
 *
 * <p>A handle starts with no references; once its count has dropped back to zero it is closed and
 * can never be referenced again. Thread-safe.
 */
public final class TableHandle {

    private static final System.Logger LOG = System.getLogger(TableHandle.class.getName());

    private final FileMeta meta;
    private final TableReader reader;
    private final Path path;
    private final Env env;
    private final Runnable onClose;
    private final AtomicInteger refs = new AtomicInteger();
    private volatile boolean obsolete;

    TableHandle(FileMeta meta, TableReader reader, Path path, Env env, Runnable onClose) {
        this.meta = meta;
        this.reader = reader;
        this.path = path;
        this.env = env;
        this.onClose = onClose;
    }

    /** Returns a handle with metadata only and no open file, for tools and tests that never read data. */
    public static TableHandle unopened(FileMeta meta) {
        return new TableHandle(meta, null, null, null, () -> { });
    }

    /** Returns the table's metadata. */
    public FileMeta meta() {
        return meta;
    }

    /** Returns the table's file number. */
    public long number() {
        return meta.number();
    }

    /** Returns the open reader. */
    public TableReader reader() {
        if (reader == null) {
            throw new IllegalStateException("table %d was never opened".formatted(meta.number()));
        }
        return reader;
    }

    /**
     * Adds a reference.
     *
     * @throws IllegalStateException if the handle has already been closed
     */
    public void ref() {
        while (true) {
            int current = refs.get();
            if (current < 0) {
                throw new IllegalStateException("table %d is already closed".formatted(meta.number()));
            }
            if (refs.compareAndSet(current, current + 1)) {
                return;
            }
        }
    }

    /** Releases a reference; the last one closes the reader and deletes the file if it is obsolete. */
    public void unref() {
        int remaining = refs.decrementAndGet();
        if (remaining < 0) {
            throw new IllegalStateException("table %d released more often than referenced".formatted(meta.number()));
        }
        if (remaining == 0 && refs.compareAndSet(0, -1)) {
            close();
        }
    }

    /** Marks the table as removed by an edit: its file is deleted once the last reference goes. */
    public void markObsolete() {
        obsolete = true;
    }

    /** Returns whether the table has been removed from the current version. */
    public boolean isObsolete() {
        return obsolete;
    }

    /** Returns the number of references, or -1 once closed. For tests. */
    public int refCount() {
        return refs.get();
    }

    /** Closes a handle that never got a reference, e.g. when the edit that opened it failed. */
    void discard() {
        if (refs.compareAndSet(0, -1)) {
            close();
        }
    }

    private void close() {
        onClose.run();
        if (reader == null) {
            return;
        }
        try {
            reader.close();
        } catch (IOException e) {
            LOG.log(Level.WARNING, "closing table " + meta.number(), e);
        }
        if (obsolete) {
            try {
                env.delete(path);
            } catch (IOException e) {
                LOG.log(Level.WARNING, "deleting obsolete table " + path.getFileName()
                        + "; it will be removed at the next open", e);
            }
        }
    }

    @Override
    public String toString() {
        return "TableHandle" + meta + (obsolete ? " obsolete" : "") + " refs=" + refs.get();
    }
}
