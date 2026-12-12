package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Owns the store's persistent metadata: the current {@link Version}, the log number, the file-number
 * counter and the compaction pointers, and keeps the MANIFEST in sync with them.
 *
 * <p>{@link #logAndApply} is the only way the table layout changes: it builds the next version
 * (opening any added tables), writes the whole new state to the MANIFEST (atomically), and only then
 * installs it and marks the tables it removed as obsolete. If anything fails, the in-memory state is
 * unchanged. Edits are serialized. The set holds one reference on the current version; use
 * {@link #acquireCurrent()} to hold one of your own.
 */
public final class VersionSet {

    private final Env env;
    private final Path dir;
    private final int numLevels;
    private final Version.Opener opener;
    private final boolean paranoid;
    private final AtomicLong nextFileNumber = new AtomicLong(1);
    private Version current;
    private volatile long logNumber;
    private byte[][] compactPointers;

    /**
     * Creates an empty version set for the store in {@code dir}; call {@link #recover()} next.
     *
     * @param opener opens the tables that edits add
     * @param paranoid whether to check every new version's invariants before installing it
     */
    public VersionSet(Env env, Path dir, int numLevels, Version.Opener opener, boolean paranoid) {
        this.env = env;
        this.dir = dir;
        this.numLevels = numLevels;
        this.opener = opener;
        this.paranoid = paranoid;
        this.current = Version.empty(numLevels);
        this.compactPointers = new byte[numLevels][];
    }

    /**
     * Loads the MANIFEST if there is one, after deleting any {@code MANIFEST.tmp} a crash left
     * behind (it was never renamed into place, so it never took effect), and opens every listed table.
     *
     * @return whether a MANIFEST existed
     * @throws IOException if the MANIFEST or a table is corrupt or missing, or the store was created
     *     with a different level count
     */
    public synchronized boolean recover() throws IOException {
        env.delete(FileNames.manifestTmp(dir));
        Optional<ManifestState> loaded = Manifest.read(env, dir);
        if (loaded.isEmpty()) {
            return false;
        }
        ManifestState state = loaded.get();
        if (state.levels() != numLevels) {
            throw new IOException("store in %s was created with %d levels, but maxLevels is %d"
                    .formatted(dir, state.levels(), numLevels));
        }
        VersionEdit edit = new VersionEdit();
        state.files().forEach(f -> edit.addFile(f.level(), f.file()));
        Version recovered = current.apply(edit, opener);
        if (paranoid) {
            try {
                recovered.checkInvariants();
            } catch (IllegalStateException e) {
                recovered.unref();
                throw new IOException("MANIFEST describes an invalid layout: " + e.getMessage(), e);
            }
        }
        current.unref();
        current = recovered;
        logNumber = state.logNumber();
        compactPointers = state.compactPointers();
        markFileNumberUsed(state.nextFileNumber() - 1);
        return true;
    }

    /**
     * Applies {@code edit}: builds the next version, persists it in the MANIFEST, then installs it and
     * marks removed tables obsolete (their files go when the last version holding them is released).
     * A table the edit removes and adds back (a trivial move) is not obsolete.
     *
     * @throws IllegalStateException if the edit doesn't fit the current version, or (with paranoid
     *     checks) the result breaks an invariant
     * @throws IOException if a table can't be opened or the MANIFEST can't be written; the in-memory
     *     state is then unchanged
     */
    public synchronized void logAndApply(VersionEdit edit) throws IOException {
        Version next = current.apply(edit, opener);
        long nextLog = edit.logNumber() != null ? edit.logNumber() : logNumber;
        byte[][] pointers = compactPointers.clone();
        for (Map.Entry<Integer, byte[]> e : edit.compactPointers().entrySet()) {
            pointers[e.getKey()] = e.getValue();
        }
        try {
            if (paranoid) {
                next.checkInvariants();
            }
            Manifest.write(env, dir, new ManifestState(nextFileNumber.get(), nextLog, numLevels, pointers, next.allFiles()));
        } catch (IOException | RuntimeException e) {
            next.unref();
            throw e;
        }
        Set<Long> kept = new HashSet<>();
        edit.added().forEach(a -> kept.add(a.file().number()));
        for (VersionEdit.DeletedFile d : edit.deleted()) {
            if (!kept.contains(d.number())) {
                current.handle(d.level(), d.number()).markObsolete();
            }
        }
        Version previous = current;
        current = next;
        logNumber = nextLog;
        compactPointers = pointers;
        previous.unref();
    }

    /** Returns the current version with a reference the caller must release. */
    public synchronized Version acquireCurrent() {
        current.ref();
        return current;
    }

    /**
     * Returns the current version without taking a reference. Only safe while no edit can run
     * concurrently, i.e. on the thread that makes the edits, or when the store is quiescent.
     */
    public synchronized Version current() {
        return current;
    }

    /** Returns the oldest log still needed for recovery. */
    public long logNumber() {
        return logNumber;
    }

    /** Returns where the next compaction of {@code level} should start, or {@code null}. */
    public synchronized byte[] compactPointer(int level) {
        return compactPointers[level];
    }

    /** Hands out a new, never-used file number for a log or a table. */
    public long newFileNumber() {
        return nextFileNumber.getAndIncrement();
    }

    /** Ensures future numbers are greater than {@code number}, e.g. one found on disk. */
    public void markFileNumberUsed(long number) {
        nextFileNumber.accumulateAndGet(number + 1, Math::max);
    }

    /** Returns the number of levels. */
    public int numLevels() {
        return numLevels;
    }

    /** Releases the set's reference on the current version; call once, at shutdown. */
    public synchronized void close() {
        current.unref();
    }
}
