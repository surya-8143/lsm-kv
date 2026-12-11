package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.version.VersionEdit.LeveledFile;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Everything the MANIFEST records: enough to rebuild the store's table layout on open.
 *
 * @param nextFileNumber the next file number to hand out
 * @param logNumber logs numbered below this have been flushed and are not replayed
 * @param levels the number of levels
 * @param compactPointers per level, where the next compaction starts; {@code null} for none
 * @param files every live table with its level
 */
public record ManifestState(long nextFileNumber, long logNumber, int levels, byte[][] compactPointers,
                            List<LeveledFile> files) {

    /** Validates and copies the components. */
    public ManifestState {
        if (compactPointers.length != levels) {
            throw new IllegalArgumentException("%d compaction pointers for %d levels".formatted(compactPointers.length, levels));
        }
        compactPointers = compactPointers.clone();
        files = List.copyOf(files);
    }

    @Override
    public byte[][] compactPointers() {
        return compactPointers.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ManifestState s && nextFileNumber == s.nextFileNumber && logNumber == s.logNumber
                && levels == s.levels && Arrays.deepEquals(compactPointers, s.compactPointers) && files.equals(s.files);
    }

    @Override
    public int hashCode() {
        return Objects.hash(nextFileNumber, logNumber, levels, files);
    }

    @Override
    public String toString() {
        return "ManifestState[nextFile=%d, log=%d, levels=%d, files=%s]".formatted(nextFileNumber, logNumber, levels, files);
    }
}
