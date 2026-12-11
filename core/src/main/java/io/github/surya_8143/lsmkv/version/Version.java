package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * An immutable snapshot of which tables make up the store, level by level.
 *
 * <ul>
 *   <li><strong>Level 0</strong> holds flushed memtables. Their key ranges may overlap, so a lookup
 *       must check every L0 file that covers the key, newest first. Kept sorted by file number,
 *       descending: a higher number was flushed later and holds newer data.</li>
 *   <li><strong>Levels 1+</strong> (filled by compaction in Phase 5) each form one sorted run of
 *       non-overlapping files, sorted by smallest key, so at most one file per level can hold a
 *       key.</li>
 * </ul>
 *
 * <p>Changes never modify a version: {@link #apply} builds a new one. Readers can therefore keep
 * using the version they started with while the store moves on.
 */
public final class Version {

    private static final Comparator<FileMeta> NEWEST_FIRST =
            Comparator.comparingLong(FileMeta::number).reversed();
    private static final Comparator<FileMeta> BY_SMALLEST_KEY =
            Comparator.comparing(FileMeta::smallest, Bytes.COMPARATOR).thenComparingLong(FileMeta::number);

    private final List<List<FileMeta>> levels;

    private Version(List<List<FileMeta>> levels) {
        this.levels = levels;
    }

    /** Returns a version with {@code numLevels} empty levels. */
    public static Version empty(int numLevels) {
        List<List<FileMeta>> levels = new ArrayList<>();
        for (int i = 0; i < numLevels; i++) {
            levels.add(List.of());
        }
        return new Version(List.copyOf(levels));
    }

    /**
     * Returns a new version with {@code edit}'s deletions and additions applied.
     *
     * @throws IllegalStateException if the edit deletes a file that isn't there or adds a file number
     *     that already exists
     * @throws IllegalArgumentException if the edit names a level outside this version
     */
    public Version apply(VersionEdit edit) {
        List<List<FileMeta>> next = new ArrayList<>();
        for (List<FileMeta> level : levels) {
            next.add(new ArrayList<>(level));
        }
        for (VersionEdit.DeletedFile d : edit.deleted()) {
            boolean removed = next.get(checkLevel(d.level())).removeIf(f -> f.number() == d.number());
            if (!removed) {
                throw new IllegalStateException("edit deletes file %d, which is not on level %d".formatted(d.number(), d.level()));
            }
        }
        Set<Long> numbers = new HashSet<>();
        for (List<FileMeta> level : next) {
            level.forEach(f -> numbers.add(f.number()));
        }
        for (VersionEdit.LeveledFile a : edit.added()) {
            if (!numbers.add(a.file().number())) {
                throw new IllegalStateException("file %d is already in the version".formatted(a.file().number()));
            }
            next.get(checkLevel(a.level())).add(a.file());
        }
        List<List<FileMeta>> frozen = new ArrayList<>();
        for (int i = 0; i < next.size(); i++) {
            List<FileMeta> level = next.get(i);
            level.sort(i == 0 ? NEWEST_FIRST : BY_SMALLEST_KEY);
            frozen.add(List.copyOf(level));
        }
        return new Version(List.copyOf(frozen));
    }

    /** Returns the files on {@code level}, in the order described in the class comment. */
    public List<FileMeta> files(int level) {
        return levels.get(level);
    }

    /** Returns the number of levels. */
    public int numLevels() {
        return levels.size();
    }

    /** Returns the total size in bytes of the files on {@code level}. */
    public long levelBytes(int level) {
        long total = 0;
        for (FileMeta f : levels.get(level)) {
            total += f.size();
        }
        return total;
    }

    /** Returns the number of files on all levels. */
    public int totalFiles() {
        int total = 0;
        for (List<FileMeta> level : levels) {
            total += level.size();
        }
        return total;
    }

    /** Returns every file with its level, level 0 first. */
    public List<VersionEdit.LeveledFile> allFiles() {
        List<VersionEdit.LeveledFile> all = new ArrayList<>();
        for (int level = 0; level < levels.size(); level++) {
            for (FileMeta f : levels.get(level)) {
                all.add(new VersionEdit.LeveledFile(level, f));
            }
        }
        return all;
    }

    private int checkLevel(int level) {
        if (level < 0 || level >= levels.size()) {
            throw new IllegalArgumentException("level %d is outside [0, %d)".formatted(level, levels.size()));
        }
        return level;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("Version");
        for (int i = 0; i < levels.size(); i++) {
            if (!levels.get(i).isEmpty()) {
                sb.append(" L").append(i).append('=').append(levels.get(i));
            }
        }
        return sb.toString();
    }
}
