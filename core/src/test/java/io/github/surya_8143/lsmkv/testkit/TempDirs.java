package io.github.surya_8143.lsmkv.testkit;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/** Temporary directories for tests that can't use JUnit's {@code @TempDir}, such as jqwik properties. */
public final class TempDirs {

    private TempDirs() {}

    /** Creates a new empty directory under the system temp directory. */
    public static Path create(String prefix) throws IOException {
        return Files.createTempDirectory("lsmkv-" + prefix + "-");
    }

    /**
     * Deletes {@code dir} and everything in it. Retries briefly, because on Windows a virus scanner
     * may hold a just-closed file open for a moment.
     */
    public static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        List<Path> paths;
        try (Stream<Path> walk = Files.walk(dir)) {
            paths = walk.sorted(Comparator.reverseOrder()).toList();
        }
        for (Path path : paths) {
            for (int attempt = 1; ; attempt++) {
                try {
                    Files.deleteIfExists(path);
                    break;
                } catch (AccessDeniedException e) {
                    if (attempt == 5) {
                        throw e;
                    }
                    try {
                        Thread.sleep(20L * attempt);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                }
            }
        }
    }
}
