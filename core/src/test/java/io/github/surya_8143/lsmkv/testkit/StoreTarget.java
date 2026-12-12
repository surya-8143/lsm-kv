package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;

/** Runs {@link OracleModel} sequences against a real {@link LsmStore} in a directory. */
public final class StoreTarget implements OracleModel.Target, Closeable {

    private final Path dir;
    private final Options options;
    private LsmStore store;

    /** Opens a store in {@code dir}. */
    public StoreTarget(Path dir, Options options) throws IOException {
        this.dir = dir;
        this.options = options;
        this.store = LsmStore.open(dir, options);
    }

    @Override
    public KvStore store() {
        return store;
    }

    @Override
    public void reopen() throws IOException {
        store.close();
        store = LsmStore.open(dir, options);
    }

    @Override
    public void flush() throws IOException {
        store.flushForTesting();
    }

    @Override
    public void compactAll() throws IOException {
        store.compactAllForTesting();
    }

    /** Returns the store currently open. */
    public LsmStore lsmStore() {
        return store;
    }

    @Override
    public void close() throws IOException {
        store.close();
    }
}
