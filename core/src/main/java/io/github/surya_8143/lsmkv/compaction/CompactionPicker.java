package io.github.surya_8143.lsmkv.compaction;

import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.Version;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;

/**
 * Decides what to compact next, LevelDB style.
 *
 * <p><strong>Which level.</strong> Every level but the last gets a score: level 0 has
 * {@code files / l0CompactionTrigger} (its files overlap, so each one costs every read a lookup), and
 * level {@code n >= 1} has {@code bytes / maxBytesForLevel(n)}, where the budget is
 * {@code level1MaxBytes} for level 1 and grows by {@code levelMultiplier} per level. The level with
 * the highest score is compacted if that score is at least 1.
 *
 * <p><strong>Which files.</strong> From level 0, all of its files (so everything left in level 0 stays
 * newer than everything in level 1). From level {@code n >= 1}, one file: the first one after the
 * level's compact pointer, wrapping around, so successive compactions sweep the key space round robin.
 * Then every file of the next level that overlaps the chosen key range.
 */
public final class CompactionPicker {

    private final Options options;

    /** Creates a picker for a store with {@code options}. */
    public CompactionPicker(Options options) {
        this.options = options;
    }

    /** Returns the byte budget of {@code level} (1 or deeper). */
    public long maxBytesForLevel(int level) {
        double bytes = options.level1MaxBytes();
        for (int i = 1; i < level; i++) {
            bytes *= options.levelMultiplier();
        }
        return (long) Math.min(bytes, Long.MAX_VALUE);
    }

    /** Returns every level's score; the last level always scores 0, since it can't be compacted. */
    public double[] scores(Version version) {
        double[] scores = new double[version.numLevels()];
        scores[0] = (double) version.files(0).size() / options.l0CompactionTrigger();
        for (int level = 1; level < version.numLevels() - 1; level++) {
            scores[level] = (double) version.levelBytes(level) / maxBytesForLevel(level);
        }
        return scores;
    }

    /**
     * Returns the compaction to run next, or {@code null} if no level scores at least 1.
     *
     * @param compactPointers where the next compaction of each level should start ({@code null}
     *     entries mean "from the beginning")
     */
    public Compaction pick(Version version, IntFunction<byte[]> compactPointers) {
        double[] scores = scores(version);
        int best = 0;
        for (int level = 1; level < scores.length; level++) {
            if (scores[level] > scores[best]) {
                best = level;
            }
        }
        if (scores[best] < 1) {
            return null;
        }
        return best == 0 ? pickLevel0(version, false) : pickRoundRobin(version, best, compactPointers.apply(best));
    }

    /** Returns whether {@link #pick} would find something to do. */
    public boolean needsCompaction(Version version) {
        for (double score : scores(version)) {
            if (score >= 1) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns a manual compaction of every file on {@code level} into the next level, or
     * {@code null} if the level is empty.
     */
    public Compaction pickWholeLevel(Version version, int level) {
        if (version.handles(level).isEmpty()) {
            return null;
        }
        if (level == 0) {
            return pickLevel0(version, true);
        }
        List<TableHandle> inputs = version.handles(level);
        return new Compaction(version, level, inputs,
                overlapping(version.handles(level + 1), smallest(inputs), largest(inputs)), true);
    }

    private Compaction pickLevel0(Version version, boolean manual) {
        List<TableHandle> inputs = version.handles(0);
        return new Compaction(version, 0, inputs, overlapping(version.handles(1), smallest(inputs), largest(inputs)), manual);
    }

    private Compaction pickRoundRobin(Version version, int level, byte[] pointer) {
        List<TableHandle> files = version.handles(level);
        TableHandle chosen = files.getFirst();
        if (pointer != null) {
            for (TableHandle f : files) {
                if (Bytes.compare(f.meta().largest(), pointer) > 0) {
                    chosen = f;
                    break;
                }
            }
        }
        return new Compaction(version, level, List.of(chosen),
                overlapping(version.handles(level + 1), chosen.meta().smallest(), chosen.meta().largest()), false);
    }

    /** Returns the tables of a sorted level whose ranges intersect {@code [smallest, largest]}. */
    static List<TableHandle> overlapping(List<TableHandle> level, byte[] smallest, byte[] largest) {
        List<TableHandle> result = new ArrayList<>();
        for (TableHandle t : level) {
            if (Bytes.compare(t.meta().largest(), smallest) >= 0 && Bytes.compare(t.meta().smallest(), largest) <= 0) {
                result.add(t);
            }
        }
        return result;
    }

    private static byte[] smallest(List<TableHandle> tables) {
        byte[] smallest = null;
        for (TableHandle t : tables) {
            if (smallest == null || Bytes.compare(t.meta().smallest(), smallest) < 0) {
                smallest = t.meta().smallest();
            }
        }
        return smallest;
    }

    private static byte[] largest(List<TableHandle> tables) {
        byte[] largest = null;
        for (TableHandle t : tables) {
            if (largest == null || Bytes.compare(t.meta().largest(), largest) > 0) {
                largest = t.meta().largest();
            }
        }
        return largest;
    }
}
