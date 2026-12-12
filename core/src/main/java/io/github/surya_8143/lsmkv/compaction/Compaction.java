package io.github.surya_8143.lsmkv.compaction;

import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import java.util.List;

/**
 * One planned compaction: merge {@code inputs} from {@code level} with the overlapping
 * {@code nextInputs} from the output level, and write the result to the output level.
 *
 * <ul>
 *   <li><b>Leveled</b> (output level = {@code level + 1}): the inputs move one level down, merged
 *       with the next level's tables they overlap.</li>
 *   <li><b>Universal</b> (output level = level = 0): {@code inputs} is a window of level-0 runs
 *       starting at the newest, and the result is one new level-0 run in their place.</li>
 * </ul>
 *
 * <p>Holds the {@link Version} the inputs were picked from; the caller keeps a reference on it while
 * the compaction runs, so the input tables stay open.
 *
 * @param version the version the inputs come from
 * @param level the input level
 * @param outputLevel where the result goes: {@code level + 1}, or 0 for a universal compaction
 * @param inputs the tables from {@code level}: newest first on level 0, sorted by key otherwise
 * @param nextInputs the tables from the output level that overlap the inputs, sorted by key; empty
 *     for a universal compaction
 * @param manual whether this is a manual compaction, which never takes the trivial-move shortcut
 */
public record Compaction(Version version, int level, int outputLevel, List<TableHandle> inputs,
                         List<TableHandle> nextInputs, boolean manual) {

    /** Creates a compaction; the lists are copied. */
    public Compaction {
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("a compaction needs at least one input");
        }
        boolean universal = level == 0 && outputLevel == 0;
        if (!universal && outputLevel != level + 1) {
            throw new IllegalArgumentException("level %d can't compact into level %d".formatted(level, outputLevel));
        }
        if (outputLevel >= version.numLevels()) {
            throw new IllegalArgumentException("level %d is the last level".formatted(level));
        }
        if (universal && !nextInputs.isEmpty()) {
            throw new IllegalArgumentException("a universal compaction has no next-level inputs");
        }
        inputs = List.copyOf(inputs);
        nextInputs = List.copyOf(nextInputs);
    }

    /** Creates a leveled compaction from {@code level} into {@code level + 1}. */
    public static Compaction leveled(Version version, int level, List<TableHandle> inputs,
                                     List<TableHandle> nextInputs, boolean manual) {
        return new Compaction(version, level, level + 1, inputs, nextInputs, manual);
    }

    /** Creates a universal compaction of {@code runs}, level-0 tables newest first. */
    public static Compaction universal(Version version, List<TableHandle> runs, boolean manual) {
        return new Compaction(version, 0, 0, runs, List.of(), manual);
    }

    /** Returns whether this merges level-0 runs into one run (universal style). */
    public boolean isUniversal() {
        return outputLevel == level;
    }

    /**
     * Returns whether outputs are cut at {@code targetFileSize}. A universal run is one table: cut
     * into pieces, it would count as several runs.
     */
    public boolean splitsOutputs() {
        return !isUniversal();
    }

    /**
     * Returns whether the compaction can just move its single input one level down, rewriting
     * nothing: there is one input and nothing to merge it with. Manual compactions always rewrite, so
     * that "compact everything" really drops every tombstone it can (LevelDB does the same).
     */
    public boolean isTrivialMove() {
        return !manual && !isUniversal() && inputs.size() == 1 && nextInputs.isEmpty();
    }

    /**
     * Returns whether no older table outside this compaction can hold {@code key}: then a tombstone
     * for it has nothing left to shadow and can be dropped.
     *
     * <p>Leveled: no level below the output level covers the key. Levels 1+ are sorted and
     * non-overlapping, so each level is one binary search. Universal: the window includes the oldest
     * run (every older run is in it) and no deeper level holds anything, as for a store switched from
     * leveled.
     */
    public boolean isBaseLevelForKey(byte[] key) {
        if (isUniversal() && inputs.size() < version.files(0).size()) {
            return false;
        }
        for (int lvl = outputLevel + 1; lvl < version.numLevels(); lvl++) {
            List<FileMeta> files = version.files(lvl);
            int lo = 0;
            int hi = files.size();
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;
                if (Bytes.compare(files.get(mid).largest(), key) < 0) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if (lo < files.size() && Bytes.compare(files.get(lo).smallest(), key) <= 0) {
                return false;
            }
        }
        return true;
    }

    /** Returns the largest key over the inputs from {@code level}: where the next compaction of it starts. */
    public byte[] largestInputKey() {
        byte[] largest = null;
        for (TableHandle t : inputs) {
            if (largest == null || Bytes.compare(t.meta().largest(), largest) > 0) {
                largest = t.meta().largest();
            }
        }
        return largest;
    }

    /** Returns the total size of the inputs from {@code level}. */
    public long inputBytes() {
        return bytes(inputs);
    }

    /** Returns the total size of the inputs from {@code level + 1}. */
    public long nextInputBytes() {
        return bytes(nextInputs);
    }

    /**
     * Returns the edit that replaces every input with {@code outputs} on the output level and, for a
     * leveled compaction, moves the level's compact pointer past the inputs.
     */
    public VersionEdit edit(List<FileMeta> outputs) {
        VersionEdit edit = new VersionEdit();
        inputs.forEach(t -> edit.deleteFile(level, t.number()));
        nextInputs.forEach(t -> edit.deleteFile(outputLevel, t.number()));
        outputs.forEach(f -> edit.addFile(outputLevel, f));
        if (!isUniversal()) {
            edit.setCompactPointer(level, largestInputKey());
        }
        return edit;
    }

    private static long bytes(List<TableHandle> tables) {
        long total = 0;
        for (TableHandle t : tables) {
            total += t.meta().size();
        }
        return total;
    }

    @Override
    public String toString() {
        if (isUniversal()) {
            return "Compaction{universal runs %s%s}".formatted(numbers(inputs), manual ? " manual" : "");
        }
        return "Compaction{L%d %s + L%d %s%s}".formatted(level, numbers(inputs), outputLevel, numbers(nextInputs),
                manual ? " manual" : "");
    }

    private static List<Long> numbers(List<TableHandle> tables) {
        return tables.stream().map(TableHandle::number).toList();
    }
}
