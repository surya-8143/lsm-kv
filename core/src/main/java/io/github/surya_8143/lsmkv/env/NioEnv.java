package io.github.surya_8143.lsmkv.env;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

/**
 * The production {@link Env}, built on {@link FileChannel}. No memory-mapped I/O is used.
 *
 * <p>Platform notes:
 * <ul>
 *   <li>{@link WritableFile#sync()} is {@code force(false)}: file data plus the metadata needed to
 *       read it back (Linux {@code fdatasync}; Windows {@code FlushFileBuffers}).</li>
 *   <li>{@link #syncDir} fsyncs the directory on Linux and macOS. On Windows a directory can't be
 *       opened as a file, and NTFS journals directory entries, so it is a no-op.</li>
 *   <li>{@link #rename} and {@link #delete} retry briefly on Windows {@link AccessDeniedException},
 *       which antivirus scanners cause by holding files open for a moment.</li>
 * </ul>
 */
public final class NioEnv implements Env {

    /** The shared instance; the class has no state. */
    public static final NioEnv INSTANCE = new NioEnv();

    private static final boolean WINDOWS =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("windows");
    private static final int RETRIES = 3;

    private NioEnv() {}

    @Override
    public WritableFile newWritableFile(Path path) throws IOException {
        return new NioWritableFile(FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING), 0);
    }

    @Override
    public WritableFile openAppendable(Path path) throws IOException {
        FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE);
        try {
            long size = channel.size();
            channel.position(size);
            return new NioWritableFile(channel, size);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    @Override
    public RandomReadFile openRandomRead(Path path) throws IOException {
        return new NioRandomReadFile(path, FileChannel.open(path, StandardOpenOption.READ));
    }

    @Override
    public SequentialFile openSequential(Path path) throws IOException {
        FileChannel channel = FileChannel.open(path, StandardOpenOption.READ);
        return new SequentialFile() {
            @Override
            public int read(ByteBuffer dst) throws IOException {
                return channel.read(dst);
            }

            @Override
            public void close() throws IOException {
                channel.close();
            }
        };
    }

    @Override
    public long size(Path path) throws IOException {
        return Files.size(path);
    }

    @Override
    public boolean exists(Path path) {
        return Files.exists(path);
    }

    @Override
    public List<Path> list(Path dir) throws IOException {
        try (Stream<Path> entries = Files.list(dir)) {
            return entries.sorted().toList();
        }
    }

    @Override
    public void delete(Path path) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                Files.deleteIfExists(path);
                return;
            } catch (AccessDeniedException e) {
                backOffOrThrow(attempt, e);
            }
        }
    }

    @Override
    public void rename(Path from, Path to) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                Files.move(from, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (AccessDeniedException e) {
                backOffOrThrow(attempt, e);
            }
        }
    }

    @Override
    public void createDirs(Path dir) throws IOException {
        Files.createDirectories(dir);
    }

    @Override
    public void syncDir(Path dir) throws IOException {
        if (WINDOWS) {
            return;
        }
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    @Override
    public void truncate(Path path, long size) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.truncate(size);
            channel.force(true);
        }
    }

    @Override
    public DirLock lock(Path path) throws IOException {
        FileChannel channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock lock;
        try {
            lock = channel.tryLock();
        } catch (OverlappingFileLockException e) {
            // This JVM already holds the lock, e.g. the same store opened twice.
            lock = null;
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
        if (lock == null) {
            channel.close();
            throw new IOException("database is locked by another process: " + path);
        }
        FileLock held = lock;
        return new DirLock() {
            @Override
            public Path path() {
                return path;
            }

            @Override
            public void close() throws IOException {
                try {
                    held.release();
                } finally {
                    channel.close();
                }
            }
        };
    }

    private static void backOffOrThrow(int attempt, AccessDeniedException e) throws IOException {
        if (!WINDOWS || attempt >= RETRIES) {
            throw e;
        }
        try {
            Thread.sleep(20L * attempt);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    /** Appends with a plain channel write; the channel's position tracks the size. */
    private static final class NioWritableFile implements WritableFile {
        private final FileChannel channel;
        private long size;

        NioWritableFile(FileChannel channel, long size) {
            this.channel = channel;
            this.size = size;
        }

        @Override
        public void append(byte[] data, int offset, int length) throws IOException {
            ByteBuffer buf = ByteBuffer.wrap(data, offset, length);
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
            size += length;
        }

        @Override
        public void sync() throws IOException {
            channel.force(false);
        }

        @Override
        public long size() {
            return size;
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }

    /** Positional reads, which don't move a shared position and so are thread-safe. */
    private record NioRandomReadFile(Path path, FileChannel channel) implements RandomReadFile {

        @Override
        public void read(long position, ByteBuffer dst) throws IOException {
            long at = position;
            while (dst.hasRemaining()) {
                int n = channel.read(dst, at);
                if (n < 0) {
                    throw new CorruptionException("short read: %s ends before offset %d (needed %d more bytes)"
                            .formatted(path.getFileName(), at, dst.remaining()));
                }
                at += n;
            }
        }

        @Override
        public long size() throws IOException {
            return channel.size();
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
