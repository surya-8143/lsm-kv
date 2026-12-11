package io.github.surya_8143.lsmkv.sstable;

import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.WritableFile;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import java.io.IOException;
import java.nio.file.Path;

/**
 * Writes one SSTable from entries added in strictly increasing key order.
 *
 * <pre>
 *   | data block × N | bloom block (Phase 4) | index block | footer (48 B) |
 * </pre>
 *
 * <p>Entries fill a {@link BlockBuilder}; once it reaches {@code blockSize} the block is written out
 * and its last key, offset and size go into the {@link IndexBlock}. {@link #finish()} writes the
 * index and the {@link Footer}, fsyncs the file and returns its {@link FileMeta}. A table is never
 * modified after that; until then it is invisible to the store, and {@link #abandon()} deletes it.
 * Tombstones are written like any other entry: they must keep shadowing older values in deeper
 * levels. Not thread-safe.
 */
public final class TableBuilder {

    private final Env env;
    private final Path path;
    private final long number;
    private final int blockSize;
    private final WritableFile file;
    private final BlockBuilder data;
    private final IndexBlock.Builder index = new IndexBlock.Builder();
    private long offset;
    private byte[] smallest;
    private byte[] largest;
    private long entries;
    private boolean closed;

    private TableBuilder(Env env, Path path, long number, int blockSize, int restartInterval, WritableFile file) {
        this.env = env;
        this.path = path;
        this.number = number;
        this.blockSize = blockSize;
        this.data = new BlockBuilder(restartInterval);
        this.file = file;
    }

    /** Creates {@code path} and returns a builder for table number {@code number}. */
    public static TableBuilder create(Env env, Path path, long number, Options options) throws IOException {
        return new TableBuilder(env, path, number, options.blockSize(), options.blockRestartInterval(),
                env.newWritableFile(path));
    }

    /**
     * Adds an entry.
     *
     * @throws IllegalArgumentException if {@code key} is not greater than the previous key
     */
    public void add(byte[] key, Value value) throws IOException {
        if (largest != null && Bytes.compare(key, largest) <= 0) {
            throw new IllegalArgumentException("table keys must strictly increase: %s after %s"
                    .formatted(Bytes.describe(key), Bytes.describe(largest)));
        }
        if (smallest == null) {
            smallest = key;
        }
        data.add(key, value);
        largest = key;
        entries++;
        if (data.estimatedSize() >= blockSize) {
            flushBlock();
        }
    }

    /** Returns the file size if the table were finished now; compaction splits outputs on it. */
    public long estimatedSize() {
        return offset + (data.isEmpty() ? 0 : data.estimatedSize()) + Footer.SIZE;
    }

    /** Returns the number of entries added. */
    public long entries() {
        return entries;
    }

    /**
     * Writes the remaining block, the index and the footer, fsyncs and closes the file.
     *
     * @throws IllegalStateException if no entries were added
     */
    public FileMeta finish() throws IOException {
        if (entries == 0) {
            throw new IllegalStateException("cannot finish an empty table");
        }
        flushBlock();
        long bloomOffset = offset;
        byte[] indexBlock = index.finish();
        long indexOffset = offset;
        append(indexBlock);
        append(new Footer(bloomOffset, 0, indexOffset, indexBlock.length, entries, Footer.FORMAT_VERSION).encode());
        file.sync();
        file.close();
        closed = true;
        return new FileMeta(number, offset, smallest, largest, entries);
    }

    /** Closes and deletes the partial file. */
    public void abandon() throws IOException {
        if (!closed) {
            closed = true;
            file.close();
        }
        env.delete(path);
    }

    private void flushBlock() throws IOException {
        if (data.isEmpty()) {
            return;
        }
        byte[] lastKey = data.lastKey();
        byte[] block = data.finish();
        index.add(lastKey, offset, block.length);
        append(block);
        data.reset();
    }

    private void append(byte[] bytes) throws IOException {
        file.append(bytes);
        offset += bytes.length;
    }
}
