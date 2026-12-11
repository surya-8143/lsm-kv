package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.env.RandomReadFile;
import io.github.surya_8143.lsmkv.env.SequentialFile;
import io.github.surya_8143.lsmkv.env.WritableFile;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/** An {@link Env} that forwards everything to {@link NioEnv}; tests override the calls they want to intercept. */
public class ForwardingEnv implements Env {

    protected final Env delegate = NioEnv.INSTANCE;

    @Override
    public WritableFile newWritableFile(Path path) throws IOException {
        return delegate.newWritableFile(path);
    }

    @Override
    public RandomReadFile openRandomRead(Path path) throws IOException {
        return delegate.openRandomRead(path);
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
