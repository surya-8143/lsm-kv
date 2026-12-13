package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.env.RandomReadFile;
import io.github.surya_8143.lsmkv.env.SequentialFile;
import io.github.surya_8143.lsmkv.env.WritableFile;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** An {@link Env} over {@link NioEnv} that counts positional reads, to prove how much I/O a lookup does. */
public final class CountingEnv implements Env {

    private final Env delegate = NioEnv.INSTANCE;
    private final AtomicLong randomReads = new AtomicLong();
    private final AtomicLong randomReadBytes = new AtomicLong();

    /** Returns how many positional reads have been made through this env. */
    public long randomReads() {
        return randomReads.get();
    }

    /** Returns how many bytes those reads requested. */
    public long randomReadBytes() {
        return randomReadBytes.get();
    }

    @Override
    public RandomReadFile openRandomRead(Path path) throws IOException {
        RandomReadFile file = delegate.openRandomRead(path);
        return new RandomReadFile() {
            @Override
            public void read(long position, ByteBuffer dst) throws IOException {
                randomReads.incrementAndGet();
                randomReadBytes.addAndGet(dst.remaining());
                file.read(position, dst);
            }

            @Override
            public long size() throws IOException {
                return file.size();
            }

            @Override
            public void close() throws IOException {
                file.close();
            }
        };
    }

    @Override
    public WritableFile newWritableFile(Path path) throws IOException {
        return delegate.newWritableFile(path);
    }

    @Override
    public WritableFile openAppendable(Path path) throws IOException {
        return delegate.openAppendable(path);
    }

    @Override
    public SequentialFile openSequential(Path path) throws IOException {
        return delegate.openSequential(path);
    }

    @Override
    public long size(Path path) throws IOException {
        return delegate.size(path);
    }

    @Override
    public boolean exists(Path path) {
        return delegate.exists(path);
    }

    @Override
    public List<Path> list(Path dir) throws IOException {
        return delegate.list(dir);
    }

    @Override
    public void delete(Path path) throws IOException {
        delegate.delete(path);
    }

    @Override
    public void rename(Path from, Path to) throws IOException {
        delegate.rename(from, to);
    }

    @Override
    public void createDirs(Path dir) throws IOException {
        delegate.createDirs(dir);
    }

    @Override
    public void syncDir(Path dir) throws IOException {
        delegate.syncDir(dir);
    }

    @Override
    public void truncate(Path path, long size) throws IOException {
        delegate.truncate(path, size);
    }

    @Override
    public DirLock lock(Path path) throws IOException {
        return delegate.lock(path);
    }
}
