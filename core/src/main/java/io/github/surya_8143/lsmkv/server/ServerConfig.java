package io.github.surya_8143.lsmkv.server;

import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;

/**
 * How the Redis-protocol server runs.
 *
 * @param dir the store's directory
 * @param bind the address to listen on; {@code 127.0.0.1} by default, {@code 0.0.0.0} to accept
 *     connections from Docker or WSL
 * @param port the TCP port; 6380 by default (Redis itself uses 6379); 0 picks a free one
 * @param fsync when acknowledged writes reach the disk; see {@link Fsync}
 * @param cacheBytes the block cache size
 * @param outputSoftLimit stop reading a client's requests while more than this many reply bytes wait
 *     for it to read them (32 MiB)
 * @param outputHardLimit close a client whose unread replies exceed this (256 MiB)
 */
public record ServerConfig(Path dir, String bind, int port, Fsync fsync, long cacheBytes,
                           long outputSoftLimit, long outputHardLimit) {

    /**
     * The durability modes, named and behaving like Redis's {@code appendfsync} settings.
     * <ul>
     *   <li>{@link #ALWAYS}: no reply goes out before the write it acknowledges is fsynced. The event
     *       loop applies a whole round of requests, fsyncs the log once, then sends all of that
     *       round's replies: group commit at the server level, which is how Redis implements
     *       {@code appendfsync always}. The store itself is opened with {@link SyncPolicy#NONE}.</li>
     *   <li>{@link #EVERYSEC}: the log is fsynced every second (the server's default): a power loss
     *       can lose up to a second of acknowledged writes; a process crash loses none.</li>
     *   <li>{@link #NO}: the OS decides when to write back.</li>
     * </ul>
     */
    public enum Fsync {
        ALWAYS, EVERYSEC, NO;

        /** The store's own sync policy in this mode. */
        public SyncPolicy storePolicy() {
            return this == EVERYSEC ? SyncPolicy.periodic(Duration.ofSeconds(1)) : SyncPolicy.NONE;
        }

        /** Parses {@code always}, {@code everysec} or {@code no}. */
        public static Fsync parse(String name) {
            return switch (name.toLowerCase(Locale.ROOT)) {
                case "always" -> ALWAYS;
                case "everysec" -> EVERYSEC;
                case "no" -> NO;
                default -> throw new IllegalArgumentException("--fsync must be always, everysec or no, not " + name);
            };
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** The default port, one above Redis's. */
    public static final int DEFAULT_PORT = 6380;

    /** Validates the settings. */
    public ServerConfig {
        Objects.requireNonNull(dir, "dir");
        Objects.requireNonNull(bind, "bind");
        Objects.requireNonNull(fsync, "fsync");
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("port must be between 0 and 65535");
        }
        if (cacheBytes < 0) {
            throw new IllegalArgumentException("cacheBytes must be at least 0");
        }
        if (outputSoftLimit <= 0 || outputHardLimit < outputSoftLimit) {
            throw new IllegalArgumentException("need 0 < outputSoftLimit <= outputHardLimit");
        }
    }

    /** The defaults for a store in {@code dir}: 127.0.0.1:6380, {@code everysec}, a 64 MiB cache. */
    public static ServerConfig defaults(Path dir) {
        return new ServerConfig(dir, "127.0.0.1", DEFAULT_PORT, Fsync.EVERYSEC, 64L << 20, 32L << 20, 256L << 20);
    }

    /**
     * Parses {@code --dir data --port 6380 --bind 127.0.0.1 --fsync everysec --cache-mb 64}; every flag
     * is optional ({@code --dir} defaults to {@code data}).
     *
     * @throws IllegalArgumentException on an unknown flag or a bad value
     */
    public static ServerConfig parse(String... args) {
        ServerConfig c = defaults(Path.of("data"));
        for (int i = 0; i < args.length; i += 2) {
            if (i + 1 >= args.length) {
                throw new IllegalArgumentException("missing a value after " + args[i]);
            }
            String value = args[i + 1];
            c = switch (args[i]) {
                case "--dir" -> c.withDir(Path.of(value));
                case "--port" -> new ServerConfig(c.dir, c.bind, parseInt(args[i], value), c.fsync, c.cacheBytes,
                        c.outputSoftLimit, c.outputHardLimit);
                case "--bind" -> new ServerConfig(c.dir, value, c.port, c.fsync, c.cacheBytes, c.outputSoftLimit,
                        c.outputHardLimit);
                case "--fsync" -> c.withFsync(Fsync.parse(value));
                case "--cache-mb" -> new ServerConfig(c.dir, c.bind, c.port, c.fsync, (long) parseInt(args[i], value) << 20,
                        c.outputSoftLimit, c.outputHardLimit);
                default -> throw new IllegalArgumentException("unknown flag " + args[i]);
            };
        }
        return c;
    }

    /** Returns a copy with another directory. */
    public ServerConfig withDir(Path newDir) {
        return new ServerConfig(newDir, bind, port, fsync, cacheBytes, outputSoftLimit, outputHardLimit);
    }

    /** Returns a copy with another listen address. */
    public ServerConfig withBind(String newBind) {
        return new ServerConfig(dir, newBind, port, fsync, cacheBytes, outputSoftLimit, outputHardLimit);
    }

    /** Returns a copy with another port. */
    public ServerConfig withPort(int newPort) {
        return new ServerConfig(dir, bind, newPort, fsync, cacheBytes, outputSoftLimit, outputHardLimit);
    }

    /** Returns a copy with another durability mode. */
    public ServerConfig withFsync(Fsync newFsync) {
        return new ServerConfig(dir, bind, port, newFsync, cacheBytes, outputSoftLimit, outputHardLimit);
    }

    /** Returns a copy with other backpressure limits. */
    public ServerConfig withOutputLimits(long soft, long hard) {
        return new ServerConfig(dir, bind, port, fsync, cacheBytes, soft, hard);
    }

    /** The store options this configuration implies. */
    public Options storeOptions() {
        return Options.defaults().toBuilder().syncPolicy(fsync.storePolicy()).blockCacheBytes(cacheBytes).build();
    }

    private static int parseInt(String flag, String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + " needs a number, not " + value, e);
        }
    }
}
