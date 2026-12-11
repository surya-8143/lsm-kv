package io.github.surya_8143.lsmkv.env;

import java.nio.file.Path;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Names of the files in a store directory.
 *
 * <pre>
 *   000041.log     write-ahead log number 41
 *   000042.sst     sorted table number 42
 *   MANIFEST       the live set of tables (rewritten atomically via MANIFEST.tmp)
 *   LOCK           held while the store is open
 * </pre>
 *
 * <p>Logs and tables share one increasing file-number counter, so a number never names two files.
 * Numbers are zero-padded to six digits, and longer numbers keep all their digits.
 */
public final class FileNames {

    /** What kind of store file a name denotes. */
    public enum FileType { LOG, TABLE, MANIFEST, MANIFEST_TMP, LOCK }

    /**
     * A parsed file name.
     *
     * @param type the kind of file
     * @param number the file number for logs and tables, 0 otherwise
     */
    public record ParsedName(FileType type, long number) {}

    private static final Pattern NUMBERED = Pattern.compile("(\\d{1,18})\\.(log|sst)");

    private FileNames() {}

    /** Returns the path of log number {@code number}. */
    public static Path logFile(Path dir, long number) {
        return dir.resolve("%06d.log".formatted(number));
    }

    /** Returns the path of table number {@code number}. */
    public static Path tableFile(Path dir, long number) {
        return dir.resolve("%06d.sst".formatted(number));
    }

    /** Returns the path of the MANIFEST. */
    public static Path manifest(Path dir) {
        return dir.resolve("MANIFEST");
    }

    /** Returns the path the MANIFEST is written to before being renamed into place. */
    public static Path manifestTmp(Path dir) {
        return dir.resolve("MANIFEST.tmp");
    }

    /** Returns the path of the LOCK file. */
    public static Path lock(Path dir) {
        return dir.resolve("LOCK");
    }

    /** Parses a file name (not a path), or returns empty if the name is not a store file. */
    public static Optional<ParsedName> parse(String fileName) {
        switch (fileName) {
            case "MANIFEST" -> {
                return Optional.of(new ParsedName(FileType.MANIFEST, 0));
            }
            case "MANIFEST.tmp" -> {
                return Optional.of(new ParsedName(FileType.MANIFEST_TMP, 0));
            }
            case "LOCK" -> {
                return Optional.of(new ParsedName(FileType.LOCK, 0));
            }
            default -> {
                Matcher m = NUMBERED.matcher(fileName);
                if (!m.matches()) {
                    return Optional.empty();
                }
                FileType type = m.group(2).equals("log") ? FileType.LOG : FileType.TABLE;
                return Optional.of(new ParsedName(type, Long.parseLong(m.group(1))));
            }
        }
    }
}
