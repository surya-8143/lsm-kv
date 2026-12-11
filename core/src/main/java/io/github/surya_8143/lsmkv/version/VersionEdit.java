package io.github.surya_8143.lsmkv.version;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A change to the set of live tables: files added and removed per level, plus updated counters. A
 * flush adds one L0 file and advances the log number; a compaction (Phase 5) removes its inputs and
 * adds its outputs in a single edit, so the change is atomic.
 */
public final class VersionEdit {

    /**
     * A file added to a level.
     *
     * @param level the level
     * @param file the file
     */
    public record LeveledFile(int level, FileMeta file) {}

    /**
     * A file removed from a level.
     *
     * @param level the level
     * @param number the file number
     */
    public record DeletedFile(int level, long number) {}

    private Long logNumber;
    private final List<LeveledFile> added = new ArrayList<>();
    private final List<DeletedFile> deleted = new ArrayList<>();
    private final Map<Integer, byte[]> compactPointers = new HashMap<>();

    /** Creates an empty edit. */
    public VersionEdit() {}

    /** Records that logs numbered below {@code number} are no longer needed for recovery. */
    public VersionEdit setLogNumber(long number) {
        logNumber = number;
        return this;
    }

    /** Adds {@code file} to {@code level}. */
    public VersionEdit addFile(int level, FileMeta file) {
        added.add(new LeveledFile(level, file));
        return this;
    }

    /** Removes file {@code number} from {@code level}. */
    public VersionEdit deleteFile(int level, long number) {
        deleted.add(new DeletedFile(level, number));
        return this;
    }

    /** Records where the next compaction of {@code level} should start. */
    public VersionEdit setCompactPointer(int level, byte[] key) {
        compactPointers.put(level, key);
        return this;
    }

    /** Returns the new log number, or {@code null} if unchanged. */
    public Long logNumber() {
        return logNumber;
    }

    /** Returns the files added. */
    public List<LeveledFile> added() {
        return Collections.unmodifiableList(added);
    }

    /** Returns the files removed. */
    public List<DeletedFile> deleted() {
        return Collections.unmodifiableList(deleted);
    }

    /** Returns the updated compaction pointers by level. */
    public Map<Integer, byte[]> compactPointers() {
        return Collections.unmodifiableMap(compactPointers);
    }

    @Override
    public String toString() {
        return "VersionEdit[log=" + logNumber + ", added=" + added + ", deleted=" + deleted + "]";
    }
}
