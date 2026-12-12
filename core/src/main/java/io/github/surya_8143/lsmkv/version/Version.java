package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An immutable snapshot of which tables make up the store, level by level, holding a reference on
 * every {@link TableHandle} it lists.
 *
 * <ul>
 *   <li><strong>Level 0</strong> holds flushed memtables. Their key ranges may overlap, so a lookup
 *       checks every L0 file that covers the key, newest first. Kept sorted by file number,
 *       descending.</li>
 *   <li><strong>Levels 1+</strong> (filled by compaction) each form one sorted run of non-overlapping
 *       files, sorted by smallest key, so at most one file per level can hold a key.</li>
 * </ul>
 *
 * <p>Changes never modify a version: {@link #apply} builds a new one. A version is reference counted
 * too: it starts with one reference for its creator, readers and compactions add their own, and
 * when the last is released it releases its tables. That is what lets a reader keep using a version
 * whose tables a compaction has since replaced.
 */
public final class Version {

    /** Opens a table that an edit adds. */
    @FunctionalInterface
    public interface Opener {
        /** Returns a handle, with no references yet, for the table {@code meta} describes. */
        TableHandle open(FileMeta meta) throws IOException;
    }

    private static final Comparator<TableHandle> NEWEST_FIRST =
            Comparator.comparingLong(TableHandle::number).reversed();
    private static final Comparator<TableHandle> BY_SMALLEST_KEY = Comparator
            .comparing((TableHandle h) -> h.meta().smallest(), Bytes.COMPARATOR)
            .thenComparingLong(TableHandle::number);

    private final List<List<TableHandle>> levels;
    private final List<List<FileMeta>> files;
    private final AtomicInteger refs = new AtomicInteger(1);

    private Version(List<List<TableHandle>> levels) {
        this.levels = levels;
        List<List<FileMeta>> metas = new ArrayList<>();
        for (List<TableHandle> level : levels) {
            metas.add(level.stream().map(TableHandle::meta).toList());
            level.forEach(TableHandle::ref);
        }
        this.files = List.copyOf(metas);
    }

    /** Returns a version with {@code numLevels} empty levels and one reference. */
    public static Version empty(int numLevels) {
        List<List<TableHandle>> levels = new ArrayList<>();
        for (int i = 0; i < numLevels; i++) {
            levels.add(List.of());
        }
        return new Version(List.copyOf(levels));
    }

    /**
     * Returns a new version, with one reference owned by the caller, that has {@code edit}'s deletions
     * and additions applied. Added tables are opened with {@code opener}; if anything fails, the ones
     * already opened are closed again. A file that the edit deletes and adds back (a trivial move to
     * another level) keeps its open handle.
     *
     * @throws IllegalStateException if the edit deletes a file that isn't there or adds a file number
     *     that already exists
     * @throws IllegalArgumentException if the edit names a level outside this version
     */
    public Version apply(VersionEdit edit, Opener opener) throws IOException {
        List<List<TableHandle>> next = new ArrayList<>();
        for (List<TableHandle> level : levels) {
            next.add(new ArrayList<>(level));
        }
        Map<Long, TableHandle> removed = new HashMap<>();
        for (VersionEdit.DeletedFile d : edit.deleted()) {
            TableHandle handle = handle(checkLevel(d.level()), d.number());
            if (handle == null || !next.get(d.level()).remove(handle)) {
                throw new IllegalStateException("edit deletes file %d, which is not on level %d".formatted(d.number(), d.level()));
            }
            removed.put(d.number(), handle);
        }
        Set<Long> numbers = new HashSet<>();
        next.forEach(level -> level.forEach(h -> numbers.add(h.number())));
        for (VersionEdit.LeveledFile a : edit.added()) {
            checkLevel(a.level());
            if (!numbers.add(a.file().number())) {
                throw new IllegalStateException("file %d is already in the version".formatted(a.file().number()));
            }
        }

        List<TableHandle> opened = new ArrayList<>();
        try {
            for (VersionEdit.LeveledFile a : edit.added()) {
                TableHandle moved = removed.get(a.file().number());
                TableHandle handle = moved != null ? moved : opener.open(a.file());
                if (moved == null) {
                    opened.add(handle);
                }
                next.get(a.level()).add(handle);
            }
        } catch (IOException | RuntimeException e) {
            opened.forEach(TableHandle::discard);
            throw e;
        }
        List<List<TableHandle>> frozen = new ArrayList<>();
        for (int i = 0; i < next.size(); i++) {
            List<TableHandle> level = next.get(i);
            level.sort(i == 0 ? NEWEST_FIRST : BY_SMALLEST_KEY);
            frozen.add(List.copyOf(level));
        }
        return new Version(List.copyOf(frozen));
    }

    /**
     * Adds a reference.
     *
     * @throws IllegalStateException if the version has already been released
     */
    public void ref() {
        while (true) {
            int current = refs.get();
            if (current <= 0) {
                throw new IllegalStateException("version already released");
            }
            if (refs.compareAndSet(current, current + 1)) {
                return;
            }
        }
    }

    /** Releases a reference; the last one releases every table. */
    public void unref() {
        int remaining = refs.decrementAndGet();
        if (remaining < 0) {
            throw new IllegalStateException("version released more often than referenced");
        }
        if (remaining == 0) {
            levels.forEach(level -> level.forEach(TableHandle::unref));
        }
    }

    /** Returns the files on {@code level}, in the order described in the class comment. */
    public List<FileMeta> files(int level) {
        return files.get(level);
    }

    /** Returns the open tables on {@code level}, in the same order as {@link #files}. */
    public List<TableHandle> handles(int level) {
        return levels.get(level);
    }

    /** Returns the handle of file {@code number} on {@code level}, or {@code null}. */
    TableHandle handle(int level, long number) {
        for (TableHandle h : levels.get(level)) {
            if (h.number() == number) {
                return h;
            }
        }
        return null;
    }

    /** Returns the number of levels. */
    public int numLevels() {
        return levels.size();
    }

    /** Returns the total size in bytes of the files on {@code level}. */
    public long levelBytes(int level) {
        long total = 0;
        for (FileMeta f : files.get(level)) {
            total += f.size();
        }
        return total;
    }

    /** Returns the number of files on all levels. */
    public int totalFiles() {
        int total = 0;
        for (List<FileMeta> level : files) {
            total += level.size();
        }
        return total;
    }

    /** Returns every file with its level, level 0 first. */
    public List<VersionEdit.LeveledFile> allFiles() {
        List<VersionEdit.LeveledFile> all = new ArrayList<>();
        for (int level = 0; level < files.size(); level++) {
            for (FileMeta f : files.get(level)) {
                all.add(new VersionEdit.LeveledFile(level, f));
            }
        }
        return all;
    }

    /**
     * Checks the structural invariants and throws {@link IllegalStateException} on the first
     * violation: level 0 strictly newest first; every deeper level sorted by smallest key with no two
     * files overlapping; no file number on two levels.
     */
    public void checkInvariants() {
        Map<Long, Integer> seen = new HashMap<>();
        for (int level = 0; level < files.size(); level++) {
            List<FileMeta> list = files.get(level);
            for (int i = 0; i < list.size(); i++) {
                FileMeta f = list.get(i);
                Integer other = seen.put(f.number(), level);
                if (other != null) {
                    throw new IllegalStateException("file %d is on levels %d and %d".formatted(f.number(), other, level));
                }
                if (i == 0) {
                    continue;
                }
                FileMeta previous = list.get(i - 1);
                if (level == 0 && previous.number() <= f.number()) {
                    throw new IllegalStateException("level 0 is not newest first at file " + f.number());
                }
                if (level > 0 && Bytes.compare(previous.largest(), f.smallest()) >= 0) {
                    throw new IllegalStateException("level %d files %d and %d overlap or are out of order"
                            .formatted(level, previous.number(), f.number()));
                }
            }
        }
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
        for (int i = 0; i < files.size(); i++) {
            if (!files.get(i).isEmpty()) {
                sb.append(" L").append(i).append('=').append(files.get(i));
            }
        }
        return sb.toString();
    }
}
