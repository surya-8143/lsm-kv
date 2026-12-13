package io.github.surya_8143.lsmkv.env;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.testkit.ChildJvm;
import io.github.surya_8143.lsmkv.testkit.LockProbeMain;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NioEnvTest {

    private final Env env = NioEnv.INSTANCE;

    @TempDir
    Path dir;

    @Test
    void writtenBytesCanBeReadBackRandomlyAndSequentially() throws IOException {
        Path file = dir.resolve("a.bin");
        try (WritableFile out = env.newWritableFile(file)) {
            out.append(utf8("hello"));
            out.append(utf8("xworldx"), 1, 5);
            assertThat(out.size()).isEqualTo(10);
            out.sync();
        }
        assertThat(env.size(file)).isEqualTo(10);

        try (RandomReadFile in = env.openRandomRead(file)) {
            assertThat(in.size()).isEqualTo(10);
            ByteBuffer buf = ByteBuffer.allocate(5);
            in.read(5, buf);
            assertThat(Bytes.string(buf.array())).isEqualTo("world");
        }
        assertThat(Bytes.string(readSequentially(file))).isEqualTo("helloworld");
    }

    @Test
    void newWritableFileTruncatesAnExistingFile() throws IOException {
        Path file = dir.resolve("a.bin");
        Files.write(file, new byte[100]);
        try (WritableFile out = env.newWritableFile(file)) {
            out.append(utf8("x"));
        }
        assertThat(env.size(file)).isEqualTo(1);
    }

    @Test
    void openAppendableContinuesAtTheEndEvenAfterATruncation() throws IOException {
        Path file = dir.resolve("a.bin");
        try (WritableFile out = env.newWritableFile(file)) {
            out.append(utf8("hello"));
        }
        try (WritableFile out = env.openAppendable(file)) {
            assertThat(out.size()).isEqualTo(5);
            out.append(utf8("world"));
            out.sync();
            assertThat(out.size()).isEqualTo(10);
        }
        assertThat(Bytes.string(readSequentially(file))).isEqualTo("helloworld");

        env.truncate(file, 3);
        try (WritableFile out = env.openAppendable(file)) {
            assertThat(out.size()).isEqualTo(3);
            out.append(utf8("p"));
        }
        assertThat(Bytes.string(readSequentially(file))).isEqualTo("help");
        assertThatThrownBy(() -> env.openAppendable(dir.resolve("missing"))).isInstanceOf(NoSuchFileException.class);
    }

    @Test
    void aShortRandomReadIsCorruption() throws IOException {
        Path file = dir.resolve("a.bin");
        Files.write(file, new byte[10]);
        try (RandomReadFile in = env.openRandomRead(file)) {
            assertThatThrownBy(() -> in.read(8, ByteBuffer.allocate(5)))
                    .isInstanceOf(CorruptionException.class).hasMessageContaining("short read");
        }
    }

    @Test
    void positionalReadsAreSafeFromManyThreads() throws Exception {
        Path file = dir.resolve("pattern.bin");
        byte[] pattern = new byte[64 * 1024];
        for (int i = 0; i < pattern.length; i++) {
            pattern[i] = (byte) (i * 31 % 251);
        }
        Files.write(file, pattern);

        try (RandomReadFile in = env.openRandomRead(file);
             ExecutorService pool = Executors.newFixedThreadPool(8)) {
            List<Future<?>> results = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                long seed = t;
                results.add(pool.submit(() -> {
                    SplittableRandom random = new SplittableRandom(seed);
                    for (int i = 0; i < 2_000; i++) {
                        int length = 1 + random.nextInt(512);
                        int position = random.nextInt(pattern.length - length);
                        ByteBuffer buf = ByteBuffer.allocate(length);
                        in.read(position, buf);
                        for (int j = 0; j < length; j++) {
                            assertThat(buf.get(j)).isEqualTo(pattern[position + j]);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) {
                result.get(1, TimeUnit.MINUTES);
            }
        }
    }

    @Test
    void listsExistsDeleteAndTruncate() throws IOException {
        Files.write(dir.resolve("b"), new byte[] {1});
        Files.write(dir.resolve("a"), new byte[] {1, 2, 3, 4});

        assertThat(env.list(dir)).extracting(p -> p.getFileName().toString()).containsExactly("a", "b");
        assertThat(env.exists(dir.resolve("a"))).isTrue();

        env.truncate(dir.resolve("a"), 2);
        assertThat(Files.readAllBytes(dir.resolve("a"))).containsExactly(1, 2);

        env.delete(dir.resolve("a"));
        env.delete(dir.resolve("a"));
        assertThat(env.exists(dir.resolve("a"))).isFalse();
    }

    @Test
    void renameReplacesTheTarget() throws IOException {
        Files.write(dir.resolve("new"), utf8("new contents"));
        Files.write(dir.resolve("current"), utf8("old"));
        env.rename(dir.resolve("new"), dir.resolve("current"));
        assertThat(Files.readAllBytes(dir.resolve("current"))).isEqualTo(utf8("new contents"));
        assertThat(env.exists(dir.resolve("new"))).isFalse();
    }

    @Test
    void createDirsAndSyncDirWork() throws IOException {
        Path nested = dir.resolve("x").resolve("y");
        env.createDirs(nested);
        env.createDirs(nested);
        assertThat(Files.isDirectory(nested)).isTrue();
        env.syncDir(nested);
    }

    @Test
    void aLockIsExclusiveWithinTheJvm() throws IOException {
        Path lockFile = dir.resolve("LOCK");
        try (DirLock lock = env.lock(lockFile)) {
            assertThat(lock.path()).isEqualTo(lockFile);
            assertThatThrownBy(() -> env.lock(lockFile))
                    .isInstanceOf(IOException.class).hasMessageContaining("locked by another process");
        }
        env.lock(lockFile).close();
    }

    @Test
    void aLockBlocksAnotherProcess() throws Exception {
        Path lockFile = dir.resolve("LOCK");
        try (DirLock held = env.lock(lockFile)) {
            assertThat(probe(held.path())).as("child exit code while the lock is held").isEqualTo(LockProbeMain.LOCKED);
        }
        assertThat(probe(lockFile)).as("child exit code after release").isEqualTo(LockProbeMain.ACQUIRED);
    }

    private static int probe(Path lockFile) throws Exception {
        Process child = ChildJvm.start(LockProbeMain.class, lockFile.toString());
        child.getInputStream().transferTo(new ByteArrayOutputStream());
        assertThat(child.waitFor(1, TimeUnit.MINUTES)).isTrue();
        return child.exitValue();
    }

    private byte[] readSequentially(Path file) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (SequentialFile in = env.openSequential(file)) {
            ByteBuffer buf = ByteBuffer.allocate(3);
            int n;
            while ((n = in.read(buf.clear())) >= 0) {
                out.write(buf.array(), 0, n);
            }
        }
        return out.toByteArray();
    }
}
