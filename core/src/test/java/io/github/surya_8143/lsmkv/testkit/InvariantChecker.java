package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.FileNames.FileType;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.Manifest;
import io.github.surya_8143.lsmkv.version.ManifestState;
import io.github.surya_8143.lsmkv.version.VersionEdit.LeveledFile;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An env that checks the table layout every time the store commits a new one. Give it to a store
 * through {@code Options.env} and call {@link #assertClean()} at the end of the test.
 *
 * <p>{@code VersionSet.logAndApply} ends by renaming {@code MANIFEST.tmp} over {@code MANIFEST}, so
 * after every such rename the checker reads the MANIFEST back from disk and checks, independently of
 * the store's own code (which runs {@code Version.checkInvariants} first, in paranoid mode):
 * <ul>
 *   <li>no table is listed twice;
 *   <li>level 0 is ordered newest first (strictly decreasing file numbers);
 *   <li>every deeper level is sorted by smallest key, with no two tables overlapping;
 *   <li>levels appear in order;
 *   <li>every listed table exists on disk, with the size the MANIFEST records.
 * </ul>
 * It also flags the deletion of any table the latest MANIFEST still lists: what recovery would need
 * must never disappear, not even for an instant.
 *
 * <p>Violations are collected rather than thrown, so the store under test behaves exactly as it
 * would without the checker. The checker is thread-safe and can watch several directories.
 */
public final class InvariantChecker extends ForwardingEnv {

    private final Map<Path, Set<Long>> listed = new ConcurrentHashMap<>();
    private final List<String> violations = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger manifestsChecked = new AtomicInteger();

    /** Checks a store on the real file system. */
    public InvariantChecker() {
        this(NioEnv.INSTANCE);
    }

    /** Checks a store whose files go through {@code delegate}, e.g. {@link NoSyncEnv#INSTANCE}. */
    public InvariantChecker(Env delegate) {
        super(delegate);
    }

    @Override
    public void rename(Path from, Path to) throws IOException {
        delegate.rename(from, to);
        if (to.getFileName().toString().equals("MANIFEST")) {
            check(to.toAbsolutePath().getParent());
        }
    }

    @Override
    public void delete(Path path) throws IOException {
        Optional<FileNames.ParsedName> name = FileNames.parse(path.getFileName().toString());
        if (name.isPresent() && name.get().type() == FileType.TABLE) {
            Path dir = path.toAbsolutePath().getParent();
            if (listed.computeIfAbsent(dir, this::readListed).contains(name.get().number())) {
                violations.add("%s: deleted table %d while the MANIFEST still lists it"
                        .formatted(dir.getFileName(), name.get().number()));
            }
        }
        delegate.delete(path);
    }

    /** Returns how many MANIFESTs were checked so far. */
    public int manifestsChecked() {
        return manifestsChecked.get();
    }

    /** Returns every violation found so far, in order. */
    public List<String> violations() {
        synchronized (violations) {
            return List.copyOf(violations);
        }
    }

    /** Throws an {@link AssertionError} listing the violations, if there are any. */
    public void assertClean() {
        List<String> found = violations();
        if (!found.isEmpty()) {
            throw new AssertionError(found.size() + " invariant violation(s) after "
                    + manifestsChecked() + " MANIFEST(s):\n  " + String.join("\n  ", found));
        }
    }

    private void check(Path dir) throws IOException {
        Optional<ManifestState> state = Manifest.read(delegate, dir);
        int n = manifestsChecked.incrementAndGet();
        if (state.isEmpty()) {
            violations.add("%s: MANIFEST #%d vanished right after it was renamed into place".formatted(dir.getFileName(), n));
            return;
        }
        String where = "%s: MANIFEST #%d".formatted(dir.getFileName(), n);
        Set<Long> numbers = new HashSet<>();
        LeveledFile previous = null;
        for (LeveledFile lf : state.get().files()) {
            FileMeta f = lf.file();
            if (!numbers.add(f.number())) {
                violations.add("%s lists table %d twice".formatted(where, f.number()));
            }
            Path table = FileNames.tableFile(dir, f.number());
            if (!delegate.exists(table)) {
                violations.add("%s lists table %d (level %d), which is not on disk".formatted(where, f.number(), lf.level()));
            } else if (delegate.size(table) != f.size()) {
                violations.add("%s lists table %d as %d bytes, but the file has %d"
                        .formatted(where, f.number(), f.size(), delegate.size(table)));
            }
            if (previous != null) {
                checkOrder(where, previous, lf);
            }
            previous = lf;
        }
        listed.put(dir, numbers);
    }

    private void checkOrder(String where, LeveledFile previous, LeveledFile current) {
        FileMeta a = previous.file();
        FileMeta b = current.file();
        if (current.level() < previous.level()) {
            violations.add("%s lists level %d after level %d".formatted(where, current.level(), previous.level()));
        } else if (current.level() == previous.level()) {
            if (current.level() == 0 && a.number() <= b.number()) {
                violations.add("%s: level 0 is not newest first (table %d before %d)".formatted(where, a.number(), b.number()));
            }
            if (current.level() > 0 && Bytes.compare(a.largest(), b.smallest()) >= 0) {
                violations.add("%s: level %d tables %d and %d overlap or are out of order"
                        .formatted(where, current.level(), a.number(), b.number()));
            }
        }
    }

    private Set<Long> readListed(Path dir) {
        try {
            Set<Long> numbers = new HashSet<>();
            Manifest.read(delegate, dir).ifPresent(s -> s.files().forEach(f -> numbers.add(f.file().number())));
            return numbers;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
