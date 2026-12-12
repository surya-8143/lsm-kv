package io.github.surya_8143.lsmkv.compaction;

import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.iterator.InternalIterator;
import io.github.surya_8143.lsmkv.iterator.LevelIterator;
import io.github.surya_8143.lsmkv.iterator.MergingIterator;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.sstable.TableBuilder;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import io.github.surya_8143.lsmkv.version.VersionSet;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;

/**
 * Runs one {@link Compaction} and records the result in the MANIFEST.
 *
 * <pre>
 * sources = level 0 ? every input table, newest first : a LevelIterator over the inputs
 *         + a LevelIterator over the next level's inputs (older than all of the above)
 * for each entry of MergingIterator(sources):     // one per key, the newest version wins
 *     drop it if it is a tombstone and no deeper level can hold the key
 *     otherwise append it to the current output, starting a new one at targetFileSize
 *         (leveled only: a universal run stays one table)
 * crash point compaction.after-outputs
 * logAndApply(delete inputs, add outputs, compact pointer)   // the commit point
 * crash point compaction.after-manifest
 * </pre>
 *
 * <p>Inputs are read past the block cache, so a compaction doesn't evict what reads are using.
 *
 * <p>Outputs are synced before the MANIFEST names them, and the inputs are deleted only when no
 * version references them any more, so a crash anywhere leaves either the old tables or the new ones
 * (plus orphan outputs, which the next open deletes). A trivial move only rewrites the MANIFEST.
 */
public final class CompactionJob {

    private static final System.Logger LOG = System.getLogger(CompactionJob.class.getName());
    /** How many entries to merge between checks of the stop flag. */
    private static final int STOP_CHECK_INTERVAL = 1024;

    private final Env env;
    private final java.nio.file.Path dir;
    private final Options options;
    private final VersionSet versions;
    private final Stats stats;
    private final BooleanSupplier stopRequested;

    /**
     * Creates a job runner.
     *
     * @param stopRequested checked while merging; when it returns true the compaction is abandoned
     *     with a {@link CancellationException}, e.g. because the store is closing
     */
    public CompactionJob(Env env, java.nio.file.Path dir, Options options, VersionSet versions, Stats stats,
                         BooleanSupplier stopRequested) {
        this.env = env;
        this.dir = dir;
        this.options = options;
        this.versions = versions;
        this.stats = stats;
        this.stopRequested = stopRequested;
    }

    /**
     * Runs {@code c}: merges its inputs into new tables (or moves its single input) and installs the
     * result with {@link VersionSet#logAndApply}. The caller installs a new super version afterwards.
     *
     * @throws CancellationException if a stop was requested; nothing was installed and the outputs
     *     written so far were deleted
     * @throws IOException if reading, writing or the MANIFEST fails; nothing was installed
     */
    public void run(Compaction c) throws IOException {
        if (c.isTrivialMove()) {
            TableHandle input = c.inputs().getFirst();
            versions.logAndApply(new VersionEdit()
                    .deleteFile(c.level(), input.number())
                    .addFile(c.outputLevel(), input.meta())
                    .setCompactPointer(c.level(), c.largestInputKey()));
            stats.recordTrivialMove(c.level());
            LOG.log(Level.DEBUG, "trivial move of table {0} to level {1}", input.number(), c.outputLevel());
            return;
        }
        List<FileMeta> outputs = merge(c);
        CrashPoints.hit("compaction.after-outputs");
        // If this fails, the outputs are left alone: the new MANIFEST may already be in place (say, the
        // rename worked but the directory sync didn't), so they may be live. The store stops writing
        // after any failure, and the next open keeps them or deletes them as orphans.
        versions.logAndApply(c.edit(outputs));
        CrashPoints.hit("compaction.after-manifest");
        long written = 0;
        for (FileMeta f : outputs) {
            written += f.size();
        }
        stats.recordCompaction(c.level(), c.outputLevel(), c.inputBytes(), c.nextInputBytes(), written);
        LOG.log(Level.DEBUG, "{0} wrote {1} tables, {2} bytes", c, outputs.size(), written);
    }

    private List<FileMeta> merge(Compaction c) throws IOException {
        List<InternalIterator> sources = new ArrayList<>();
        if (c.level() == 0) {
            for (TableHandle t : c.inputs()) {
                sources.add(t.reader().compactionIterator());
            }
        } else {
            sources.add(new LevelIterator(c.inputs(), true));
        }
        if (!c.nextInputs().isEmpty()) {
            sources.add(new LevelIterator(c.nextInputs(), true));
        }

        List<FileMeta> outputs = new ArrayList<>();
        TableBuilder builder = null;
        try (MergingIterator merged = new MergingIterator(sources)) {
            long entries = 0;
            for (merged.seekToFirst(); merged.isValid(); merged.next()) {
                if (++entries % STOP_CHECK_INTERVAL == 0 && stopRequested.getAsBoolean()) {
                    throw new CancellationException("compaction abandoned: the store is closing");
                }
                Value value = merged.value();
                if (value.tombstone() && c.isBaseLevelForKey(merged.key())) {
                    continue;
                }
                if (builder == null) {
                    long number = versions.newFileNumber();
                    builder = TableBuilder.create(env, FileNames.tableFile(dir, number), number, options);
                }
                builder.add(merged.key(), value);
                if (c.splitsOutputs() && builder.estimatedSize() >= options.targetFileSize()) {
                    outputs.add(builder.finish());
                    builder = null;
                }
            }
            if (builder != null) {
                outputs.add(builder.finish());
                builder = null;
            }
            return outputs;
        } catch (IOException | RuntimeException e) {
            if (builder != null) {
                try {
                    builder.abandon();
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            deleteQuietly(outputs, e);
            throw e;
        }
    }

    private void deleteQuietly(List<FileMeta> outputs, Exception primary) {
        for (FileMeta f : outputs) {
            try {
                env.delete(FileNames.tableFile(dir, f.number()));
            } catch (IOException e) {
                primary.addSuppressed(e);
            }
        }
    }
}
