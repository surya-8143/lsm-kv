package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.WritableFile;
import java.io.IOException;
import java.nio.file.Path;

/**
 * An env whose file and directory syncs do nothing. For tests of logical behavior (the oracle), where
 * fsync can't change the outcome because no test simulates a crash, but costs milliseconds per table
 * and per MANIFEST rewrite on Windows. Durability tests use {@link FaultInjectionEnv} or real crashes.
 */
public final class NoSyncEnv extends ForwardingEnv {

    /** The shared instance; it has no state. */
    public static final NoSyncEnv INSTANCE = new NoSyncEnv();

    private NoSyncEnv() {}

    @Override
    public WritableFile newWritableFile(Path path) throws IOException {
        return withoutSync(delegate.newWritableFile(path));
    }

    @Override
    public WritableFile openAppendable(Path path) throws IOException {
        return withoutSync(delegate.openAppendable(path));
    }

    private static WritableFile withoutSync(WritableFile file) {
        return new WritableFile() {
            @Override
            public void append(byte[] data, int offset, int length) throws IOException {
                file.append(data, offset, length);
            }

            @Override
            public void sync() {
                // Deliberately nothing.
            }

            @Override
            public long size() {
                return file.size();
            }

            @Override
            public void close() throws IOException {
                file.close();
            }
        };
    }

    @Override
    public void syncDir(Path dir) {
        // Deliberately nothing.
    }
}
