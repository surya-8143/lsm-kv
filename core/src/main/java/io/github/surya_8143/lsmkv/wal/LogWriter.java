package io.github.surya_8143.lsmkv.wal;

import io.github.surya_8143.lsmkv.env.WritableFile;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import java.io.Closeable;
import java.io.IOException;

/**
 * Appends checksummed records ({@link FramedRecord}) to a log file. Each record is one encoded
 * {@code WriteBatch}, written with a single {@code write} call.
 *
 * <p>An appended record survives a process crash as soon as {@link #addRecord} returns (it is in the
 * OS page cache), but survives a power loss only after {@link #sync}. A crash in the middle of
 * {@code addRecord} can leave a partial record at the end of the file, a <em>torn tail</em>, which
 * {@link LogReader} detects by its checksum. Not thread-safe.
 */
public final class LogWriter implements Closeable {

    private final WritableFile file;

    /** Writes records to {@code file}, which the writer now owns. */
    public LogWriter(WritableFile file) {
        this.file = file;
    }

    /**
     * Appends one record.
     *
     * @throws IllegalArgumentException if the payload exceeds {@link FramedRecord#MAX_PAYLOAD_BYTES}
     */
    public void addRecord(byte[] payload) throws IOException {
        file.append(FramedRecord.encode(payload));
    }

    /** Forces every appended record to stable storage. */
    public void sync() throws IOException {
        file.sync();
    }

    /** Returns the log's size in bytes. */
    public long size() {
        return file.size();
    }

    @Override
    public void close() throws IOException {
        file.close();
    }
}
