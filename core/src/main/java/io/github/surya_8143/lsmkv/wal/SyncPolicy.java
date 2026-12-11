package io.github.surya_8143.lsmkv.wal;

import java.time.Duration;
import java.util.Objects;

/**
 * When the write-ahead log is fsynced, which decides what a crash can lose.
 *
 * <table>
 *   <caption>What survives</caption>
 *   <tr><th>Policy</th><th>Process crash (kill -9)</th><th>Power loss / OS crash</th></tr>
 *   <tr><td>{@link EveryWrite}</td><td>every acknowledged write</td><td>every acknowledged write</td></tr>
 *   <tr><td>{@link Periodic}</td><td>every acknowledged write</td><td>writes acknowledged before the last sync</td></tr>
 *   <tr><td>{@link None}</td><td>every acknowledged write</td><td>whatever the OS happened to flush</td></tr>
 * </table>
 *
 * <p>A process crash loses nothing under any policy, because acknowledged writes are already in the
 * OS page cache, which outlives the process. Only an OS crash or power loss discards the page cache.
 * These map to Redis's {@code appendfsync always | everysec | no}.
 */
public sealed interface SyncPolicy {

    /** Sync before acknowledging every write. Group commit shares one sync among concurrent writers. */
    SyncPolicy EVERY_WRITE = new EveryWrite();

    /** Never sync explicitly; the OS writes the page cache back on its own schedule. */
    SyncPolicy NONE = new None();

    /** Returns a policy that syncs every {@code interval} from a background thread. */
    static SyncPolicy periodic(Duration interval) {
        return new Periodic(interval);
    }

    /** Returns whether every write must be synced before it is acknowledged. */
    default boolean syncsEveryWrite() {
        return this instanceof EveryWrite;
    }

    /** Sync on every write. */
    record EveryWrite() implements SyncPolicy {}

    /**
     * Sync from a background daemon thread every {@code interval}.
     *
     * @param interval time between syncs; must be positive
     */
    record Periodic(Duration interval) implements SyncPolicy {
        /** Validates the interval. */
        public Periodic {
            Objects.requireNonNull(interval, "interval");
            if (interval.isZero() || interval.isNegative()) {
                throw new IllegalArgumentException("sync interval must be positive, got " + interval);
            }
        }
    }

    /** Never sync explicitly. */
    record None() implements SyncPolicy {}
}
