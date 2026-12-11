package io.github.surya_8143.lsmkv.env;

import java.io.Closeable;
import java.nio.file.Path;

/**
 * An exclusive lock on a store directory's {@code LOCK} file, held while the store is open so that
 * two processes never write the same files. Closing releases it. The operating system also releases
 * it if the process dies, so a crash never leaves a stale lock behind.
 */
public interface DirLock extends Closeable {

    /** Returns the locked file. */
    Path path();
}
