package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.NioEnv;
import java.io.IOException;
import java.nio.file.Path;

/** Child-process probe: tries to take the lock file given as the first argument and exits with a code. */
public final class LockProbeMain {

    /** The lock was free and has been taken and released. */
    public static final int ACQUIRED = 0;

    /** Another process holds the lock. */
    public static final int LOCKED = 3;

    /** Something else went wrong. */
    public static final int ERROR = 4;

    private LockProbeMain() {}

    /** Entry point: {@code LockProbeMain <lock file>}. */
    public static void main(String[] args) {
        try (DirLock lock = NioEnv.INSTANCE.lock(Path.of(args[0]))) {
            System.exit(lock != null ? ACQUIRED : ERROR);
        } catch (IOException e) {
            System.exit(e.getMessage() != null && e.getMessage().contains("locked") ? LOCKED : ERROR);
        }
    }
}
