package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Owns the store's persistent metadata: the current {@link Version}, the log number, the file-number
 * counter and the compaction pointers, and keeps the MANIFEST in sync with them.
 *
 * <p>{@link #logAndApply} is the only way the table layout changes: it builds the next version,
 * writes the whole new state to the MANIFEST (atomically), and only then installs it. If writing
 * fails, nothing changes in memory either. Edits are serialized; {@link #current()} can be read from
 * any thread.
 */
public final class VersionSet {

    private final Env env;
    private final Path dir;
    private final int numLevels;
    private final AtomicLong nextFileNumber = new AtomicLong(1);
    private volatile Version current;
    private volatile long logNumber;
    private byte[][] compactPointers;

    /** Creates an empty version set for the store in {@code dir}; call {@link #recover()} next. */
    public VersionSet(Env env, Path dir, int numLevels) {
        this.env = env;
        this.dir = dir;
        this.numLevels = numLevels;
        this.current = Version.empty(numLevels);
        this.compactPointers = new byte[numLevels][];
    }

    /**
     * Loads the MANIFEST if there is one, after deleting any {@code MANIFEST.tmp} a crash left
     * behind (it was never renamed into place, so it never took effect).
     *
     * @return whether a MANIFEST existed
     * @throws IOException if the MANIFEST is corrupt or was written with a different level count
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
        current = Version.empty(numLevels).apply(edit);
        logNumber = state.logNumber();
        compactPointers = state.compactPointers();
        markFileNumberUsed(state.nextFileNumber() - 1);
        return true;
    }

    /**
     * Applies {@code edit}: builds the next version, persists it in the MANIFEST, then installs it.
     *
     * @throws IllegalStateException if the edit doesn't fit the current version
     * @throws IOException if the MANIFEST can't be written; the in-memory state is then unchanged
     */
    public synchronized void logAndApply(VersionEdit edit) throws IOException {
        Version next = current.apply(edit);
        long nextLog = edit.logNumber() != null ? edit.logNumber() : logNumber;
        byte[][] pointers = compactPointers.clone();
        for (Map.Entry<Integer, byte[]> e : edit.compactPointers().entrySet()) {
            pointers[e.getKey()] = e.getValue();
        }
        Manifest.write(env, dir, new ManifestState(nextFileNumber.get(), nextLog, numLevels, pointers, next.allFiles()));
        current = next;
        logNumber = nextLog;
        compactPointers = pointers;
    }

    /** Returns the current version. */
    public Version current() {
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
}
