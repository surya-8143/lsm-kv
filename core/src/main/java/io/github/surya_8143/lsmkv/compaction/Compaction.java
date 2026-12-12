package io.github.surya_8143.lsmkv.compaction;

import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import java.util.List;

/**
 * One planned compaction: merge {@code inputs} from {@code level} with the overlapping
 * {@code nextInputs} from {@code level + 1}, writing the result to {@code level + 1}.
 *
 * <p>Holds the {@link Version} the inputs were picked from; the caller keeps a reference on it while
 * the compaction runs, so the input tables stay open.
 *
 * @param version the version the inputs come from
 * @param level the input level; the output goes to {@code level + 1}
 * @param inputs the tables from {@code level}: newest first on level 0, sorted by key otherwise
 * @param nextInputs the tables from {@code level + 1} that overlap the inputs, sorted by key
 * @param manual whether this is a manual compaction, which never takes the trivial-move shortcut
 */
public record Compaction(Version version, int level, List<TableHandle> inputs, List<TableHandle> nextInputs,
                         boolean manual) {

    /** Creates a compaction; the lists are copied. */
    public Compaction {
        if (inputs.isEmpty()) {
            throw new IllegalArgumentException("a compaction needs at least one input");
        }
        if (level + 1 >= version.numLevels()) {
            throw new IllegalArgumentException("level %d is the last level".formatted(level));
        }
        inputs = List.copyOf(inputs);
        nextInputs = List.copyOf(nextInputs);
    }

    /** Returns the level the output is written to. */
    public int outputLevel() {
        return level + 1;
    }

    /**
     * Returns whether the compaction can just move its single input one level down, rewriting
     * nothing: there is one input and nothing to merge it with. Manual compactions always rewrite, so
     * that "compact everything" really drops every tombstone it can (LevelDB does the same).
     */
    public boolean isTrivialMove() {
        return !manual && inputs.size() == 1 && nextInputs.isEmpty();
    }

    /**
     * Returns whether no level below the output level can hold {@code key}: then a tombstone for it has
     * nothing left to shadow and can be dropped. Levels 1+ are sorted and non-overlapping, so each
     * level is one binary search.
     */
    public boolean isBaseLevelForKey(byte[] key) {
        for (int lvl = outputLevel() + 1; lvl < version.numLevels(); lvl++) {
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
     * Returns the edit that replaces every input with {@code outputs} on the output level and moves
     * the level's compact pointer past the inputs.
     */
    public VersionEdit edit(List<FileMeta> outputs) {
        VersionEdit edit = new VersionEdit();
        inputs.forEach(t -> edit.deleteFile(level, t.number()));
        nextInputs.forEach(t -> edit.deleteFile(outputLevel(), t.number()));
        outputs.forEach(f -> edit.addFile(outputLevel(), f));
        edit.setCompactPointer(level, largestInputKey());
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
        return "Compaction{L%d %s + L%d %s%s}".formatted(level, numbers(inputs), outputLevel(), numbers(nextInputs),
                manual ? " manual" : "");
    }

    private static List<Long> numbers(List<TableHandle> tables) {
        return tables.stream().map(TableHandle::number).toList();
    }
}
