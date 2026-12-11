package io.github.surya_8143.lsmkv.testkit;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;

import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import io.github.surya_8143.lsmkv.version.VersionSet;
import java.io.IOException;
import java.nio.file.Path;

/**
 * Child process for the MANIFEST crash test: applies two edits to the version set in {@code args[0]}.
 * Run with {@code -Dlsmkv.crashpoint=manifest.after-tmp-write -Dlsmkv.crashpoint.skip=1}, it halts
 * after writing the second edit's temp file but before renaming it into place.
 */
public final class ManifestCrashMain {

    private ManifestCrashMain() {}

    /** Entry point: {@code ManifestCrashMain <dir>}. */
    public static void main(String[] args) throws IOException {
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, Path.of(args[0]), 7, TableHandle::unopened, true);
        versions.recover();
        versions.logAndApply(new VersionEdit().addFile(0, file(10)).setLogNumber(1));
        versions.logAndApply(new VersionEdit().addFile(0, file(11)).setLogNumber(2));
        System.out.println("second edit completed: the crash point did not fire");
    }

    private static FileMeta file(long number) {
        return new FileMeta(number, 100, utf8("a"), utf8("z"), 1);
    }
}
