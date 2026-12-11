package io.github.surya_8143.lsmkv.testing;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Named places in the write path where crash tests can stop the process dead.
 *
 * <p>When the JVM is started with {@code -Dlsmkv.crashpoint=<name>}, the matching {@link #hit} calls
 * {@link Runtime#halt(int)} with {@link #EXIT_CODE}: no shutdown hooks, no {@code finally} blocks, no
 * buffered data flushed, as close to a {@code kill -9} at that exact instruction as Java allows.
 * {@code -Dlsmkv.crashpoint.skip=<n>} lets the first {@code n} hits pass, so a test can crash
 * mid-workload rather than at the first write.
 *
 * <p>Points in the store: {@code wal.after-append} (record written, not yet synced or applied) and
 * {@code wal.after-sync} (synced, not yet applied or acknowledged). Without the property, {@link #hit}
 * is a check of a {@code static final null}, which the JIT removes.
 */
public final class CrashPoints {

    /** The exit code of a halted process, distinguishable from a kill or a normal exit. */
    public static final int EXIT_CODE = 77;

    private static final String TARGET = System.getProperty("lsmkv.crashpoint");
    private static final AtomicLong SKIPS_LEFT = new AtomicLong(Long.getLong("lsmkv.crashpoint.skip", 0));

    private CrashPoints() {}

    /** Halts the JVM if {@code name} is the configured crash point and its skips are used up. */
    public static void hit(String name) {
        if (TARGET != null && TARGET.equals(name) && SKIPS_LEFT.getAndDecrement() <= 0) {
            Runtime.getRuntime().halt(EXIT_CODE);
        }
    }
}
