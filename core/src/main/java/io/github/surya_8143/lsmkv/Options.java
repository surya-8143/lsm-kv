package io.github.surya_8143.lsmkv;

import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.util.Objects;

/**
 * Immutable store configuration. Start from {@link #defaults()} or {@link #forTesting()} and adjust
 * with {@link #toBuilder()}.
 *
 * <p>Sizes are in bytes. Settings for features built in later phases (tables, Bloom filters, the
 * block cache, compaction) are accepted now and take effect when those features exist.
 *
 * @param memtableSize how large the memtable grows before it is flushed to disk
 * @param blockSize target size of an SSTable data block
 * @param blockRestartInterval keys between restart points (full, uncompressed keys) inside a block
 * @param targetFileSize compaction outputs are split at this size
 * @param l0CompactionTrigger level-0 file count that makes L0 → L1 compaction due
 * @param l0SlowdownTrigger level-0 file count at which each write is delayed by 1 ms
 * @param l0StopTrigger level-0 file count at which writes wait for compaction
 * @param level1MaxBytes size budget of level 1
 * @param levelMultiplier each level's budget is this many times the previous level's
 * @param maxLevels number of levels, L0 included
 * @param compactionStyle leveled (the default) or universal; see {@link CompactionStyle}
 * @param bloomBitsPerKey Bloom filter bits per key; 0 disables filters
 * @param blockCacheBytes capacity of the shared block cache; 0 disables it
 * @param maxKeySize largest accepted key
 * @param maxValueSize largest accepted value
 * @param paranoidChecks whether to treat any suspicious data as corruption rather than skip it
 * @param syncPolicy when the write-ahead log is fsynced
 * @param env the file system the store uses
 */
public record Options(
        long memtableSize,
        int blockSize,
        int blockRestartInterval,
        long targetFileSize,
        int l0CompactionTrigger,
        int l0SlowdownTrigger,
        int l0StopTrigger,
        long level1MaxBytes,
        int levelMultiplier,
        int maxLevels,
        CompactionStyle compactionStyle,
        int bloomBitsPerKey,
        long blockCacheBytes,
        int maxKeySize,
        int maxValueSize,
        boolean paranoidChecks,
        SyncPolicy syncPolicy,
        Env env) {

    private static final int KIB = 1024;
    private static final int MIB = 1024 * KIB;

    /** The most levels a store can have (L0-L6, as in LevelDB). */
    public static final int MAX_LEVELS_LIMIT = 7;

    /** Hard ceiling for {@link #maxKeySize()}. */
    public static final int KEY_SIZE_LIMIT = MIB;

    /** Hard ceiling for {@link #maxValueSize()}, so a one-value batch always fits in a log record. */
    public static final int VALUE_SIZE_LIMIT = 32 * MIB;

    /** Validates every setting. */
    public Options {
        positive("memtableSize", memtableSize);
        positive("blockSize", blockSize);
        positive("blockRestartInterval", blockRestartInterval);
        positive("targetFileSize", targetFileSize);
        positive("l0CompactionTrigger", l0CompactionTrigger);
        check(l0SlowdownTrigger >= l0CompactionTrigger,
                "l0SlowdownTrigger (%d) must be >= l0CompactionTrigger (%d)", l0SlowdownTrigger, l0CompactionTrigger);
        check(l0StopTrigger >= l0SlowdownTrigger,
                "l0StopTrigger (%d) must be >= l0SlowdownTrigger (%d)", l0StopTrigger, l0SlowdownTrigger);
        positive("level1MaxBytes", level1MaxBytes);
        check(levelMultiplier >= 2, "levelMultiplier must be >= 2, got %d", levelMultiplier);
        check(maxLevels >= 2 && maxLevels <= MAX_LEVELS_LIMIT,
                "maxLevels must be in [2, %d], got %d", MAX_LEVELS_LIMIT, maxLevels);
        Objects.requireNonNull(compactionStyle, "compactionStyle");
        check(bloomBitsPerKey >= 0 && bloomBitsPerKey <= 64, "bloomBitsPerKey must be in [0, 64], got %d", bloomBitsPerKey);
        check(blockCacheBytes >= 0, "blockCacheBytes must be >= 0, got %d", blockCacheBytes);
        check(maxKeySize >= 1 && maxKeySize <= KEY_SIZE_LIMIT,
                "maxKeySize must be in [1, %d], got %d", KEY_SIZE_LIMIT, maxKeySize);
        check(maxValueSize >= 0 && maxValueSize <= VALUE_SIZE_LIMIT,
                "maxValueSize must be in [0, %d], got %d", VALUE_SIZE_LIMIT, maxValueSize);
        Objects.requireNonNull(syncPolicy, "syncPolicy");
        Objects.requireNonNull(env, "env");
    }

    /** Production settings, matching LevelDB's defaults where they overlap. */
    public static Options defaults() {
        return new Builder().build();
    }

    /**
     * Tiny sizes for tests: a 4 KiB memtable, 256-byte blocks and an 8 KiB file target, so that a
     * few hundred writes already exercise flushes, multiple levels and compaction.
     */
    public static Options forTesting() {
        return new Builder()
                .memtableSize(4 * KIB)
                .blockSize(256)
                .blockRestartInterval(4)
                .targetFileSize(8 * KIB)
                .level1MaxBytes(32 * KIB)
                .blockCacheBytes(64 * KIB)
                .build();
    }

    /** Returns a builder initialised with {@link #defaults()}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns a builder initialised with these settings. */
    public Builder toBuilder() {
        return new Builder(this);
    }

    private static void positive(String name, long value) {
        check(value > 0, "%s must be > 0, got %d", name, value);
    }

    private static void check(boolean condition, String format, Object... args) {
        if (!condition) {
            throw new IllegalArgumentException(format.formatted(args));
        }
    }

    /** Mutable builder for {@link Options}; {@link #build()} validates. */
    public static final class Builder {
        private long memtableSize = 4 * MIB;
        private int blockSize = 4 * KIB;
        private int blockRestartInterval = 16;
        private long targetFileSize = 2 * MIB;
        private int l0CompactionTrigger = 4;
        private int l0SlowdownTrigger = 8;
        private int l0StopTrigger = 12;
        private long level1MaxBytes = 10 * MIB;
        private int levelMultiplier = 10;
        private int maxLevels = 7;
        private CompactionStyle compactionStyle = CompactionStyle.LEVELED;
        private int bloomBitsPerKey = 10;
        private long blockCacheBytes = 64 * MIB;
        private int maxKeySize = 16 * KIB;
        private int maxValueSize = 4 * MIB;
        private boolean paranoidChecks = true;
        private SyncPolicy syncPolicy = SyncPolicy.EVERY_WRITE;
        private Env env = NioEnv.INSTANCE;

        private Builder() {}

        private Builder(Options o) {
            memtableSize = o.memtableSize;
            blockSize = o.blockSize;
            blockRestartInterval = o.blockRestartInterval;
            targetFileSize = o.targetFileSize;
            l0CompactionTrigger = o.l0CompactionTrigger;
            l0SlowdownTrigger = o.l0SlowdownTrigger;
            l0StopTrigger = o.l0StopTrigger;
            level1MaxBytes = o.level1MaxBytes;
            levelMultiplier = o.levelMultiplier;
            maxLevels = o.maxLevels;
            compactionStyle = o.compactionStyle;
            bloomBitsPerKey = o.bloomBitsPerKey;
            blockCacheBytes = o.blockCacheBytes;
            maxKeySize = o.maxKeySize;
            maxValueSize = o.maxValueSize;
            paranoidChecks = o.paranoidChecks;
            syncPolicy = o.syncPolicy;
            env = o.env;
        }

        /** Sets {@link Options#memtableSize()}. */
        public Builder memtableSize(long bytes) {
            memtableSize = bytes;
            return this;
        }

        /** Sets {@link Options#blockSize()}. */
        public Builder blockSize(int bytes) {
            blockSize = bytes;
            return this;
        }

        /** Sets {@link Options#blockRestartInterval()}. */
        public Builder blockRestartInterval(int keys) {
            blockRestartInterval = keys;
            return this;
        }

        /** Sets {@link Options#targetFileSize()}. */
        public Builder targetFileSize(long bytes) {
            targetFileSize = bytes;
            return this;
        }

        /** Sets {@link Options#l0CompactionTrigger()}. */
        public Builder l0CompactionTrigger(int files) {
            l0CompactionTrigger = files;
            return this;
        }

        /** Sets {@link Options#l0SlowdownTrigger()}. */
        public Builder l0SlowdownTrigger(int files) {
            l0SlowdownTrigger = files;
            return this;
        }

        /** Sets {@link Options#l0StopTrigger()}. */
        public Builder l0StopTrigger(int files) {
            l0StopTrigger = files;
            return this;
        }

        /** Sets {@link Options#level1MaxBytes()}. */
        public Builder level1MaxBytes(long bytes) {
            level1MaxBytes = bytes;
            return this;
        }

        /** Sets {@link Options#levelMultiplier()}. */
        public Builder levelMultiplier(int multiplier) {
            levelMultiplier = multiplier;
            return this;
        }

        /** Sets {@link Options#maxLevels()}. */
        public Builder maxLevels(int levels) {
            maxLevels = levels;
            return this;
        }

        /** Sets {@link Options#compactionStyle()}. */
        public Builder compactionStyle(CompactionStyle style) {
            compactionStyle = style;
            return this;
        }

        /** Sets {@link Options#bloomBitsPerKey()}; 0 disables Bloom filters. */
        public Builder bloomBitsPerKey(int bits) {
            bloomBitsPerKey = bits;
            return this;
        }

        /** Sets {@link Options#blockCacheBytes()}; 0 disables the block cache. */
        public Builder blockCacheBytes(long bytes) {
            blockCacheBytes = bytes;
            return this;
        }

        /** Sets {@link Options#maxKeySize()}. */
        public Builder maxKeySize(int bytes) {
            maxKeySize = bytes;
            return this;
        }

        /** Sets {@link Options#maxValueSize()}. */
        public Builder maxValueSize(int bytes) {
            maxValueSize = bytes;
            return this;
        }

        /** Sets {@link Options#paranoidChecks()}. */
        public Builder paranoidChecks(boolean enabled) {
            paranoidChecks = enabled;
            return this;
        }

        /** Sets {@link Options#syncPolicy()}. */
        public Builder syncPolicy(SyncPolicy policy) {
            syncPolicy = policy;
            return this;
        }

        /** Sets {@link Options#env()}. */
        public Builder env(Env fileSystem) {
            env = fileSystem;
            return this;
        }

        /**
         * Returns the configured options.
         *
         * @throws IllegalArgumentException if a setting is out of range
         */
        public Options build() {
            return new Options(memtableSize, blockSize, blockRestartInterval, targetFileSize,
                    l0CompactionTrigger, l0SlowdownTrigger, l0StopTrigger, level1MaxBytes, levelMultiplier,
                    maxLevels, compactionStyle, bloomBitsPerKey, blockCacheBytes, maxKeySize, maxValueSize, paranoidChecks,
                    syncPolicy, env);
        }
    }
}
