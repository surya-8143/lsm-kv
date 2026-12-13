package io.github.surya_8143.lsmkv.env;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * Every file-system operation the store performs, behind one interface.
 *
 * <p>The production implementation is {@link NioEnv}. Tests substitute wrappers that count I/O or
 * inject failures, including a fault-injecting env that simulates power loss by discarding unsynced
 * data. That is only possible because no store code touches {@code java.nio.file} directly.
 */
public interface Env {

    /** Creates {@code path}, or truncates it if it exists, and opens it for appending. */
    WritableFile newWritableFile(Path path) throws IOException;

    /**
     * Opens the existing file {@code path} for appending after its current end. Its {@link
     * WritableFile#size()} starts at the file's length.
     *
     * @throws java.nio.file.NoSuchFileException if {@code path} doesn't exist
     */
    WritableFile openAppendable(Path path) throws IOException;

    /** Opens {@code path} for thread-safe positional reads. */
    RandomReadFile openRandomRead(Path path) throws IOException;

    /** Opens {@code path} for reading from start to end. */
    SequentialFile openSequential(Path path) throws IOException;

    /** Returns the size of {@code path} in bytes. */
    long size(Path path) throws IOException;

    /** Returns whether {@code path} exists. */
    boolean exists(Path path);

    /** Returns the entries of {@code dir}, sorted by name. */
    List<Path> list(Path dir) throws IOException;

    /** Deletes {@code path}; deleting a missing file is not an error. */
    void delete(Path path) throws IOException;

    /** Atomically renames {@code from} to {@code to}, replacing {@code to} if it exists. */
    void rename(Path from, Path to) throws IOException;

    /** Creates {@code dir} and any missing parents. */
    void createDirs(Path dir) throws IOException;

    /**
     * Makes the creation, deletion and renaming of entries in {@code dir} durable. Needed on Linux,
     * where fsyncing a file does not persist its directory entry. A no-op on Windows.
     */
    void syncDir(Path dir) throws IOException;

    /** Shortens {@code path} to {@code size} bytes and makes the change durable. */
    void truncate(Path path, long size) throws IOException;

    /**
     * Takes an exclusive lock on {@code path}, creating the file if needed.
     *
     * @throws IOException if another process, or another store in this JVM, holds the lock
     */
    DirLock lock(Path path) throws IOException;
}
