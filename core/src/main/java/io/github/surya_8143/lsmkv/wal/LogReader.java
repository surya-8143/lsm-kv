package io.github.surya_8143.lsmkv.wal;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.SequentialFile;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * Reads the records of a log written by {@link LogWriter}, stopping at the first record that is
 * incomplete or fails its checksum.
 *
 * <p>A bad record has two possible causes:
 * <ul>
 *   <li><strong>A torn tail:</strong> the process or machine died while the last record was being
 *       written. This is normal; the incomplete record was never acknowledged, so dropping it loses
 *       nothing that was promised.</li>
 *   <li><strong>Real corruption:</strong> bytes changed after they were written (a disk or software
 *       bug). Silently dropping every later record would lose acknowledged writes.</li>
 * </ul>
 * The reader tells them apart: after a bad record it scans the rest of the file, at every byte
 * offset, for a complete frame with a valid checksum. A torn write can only be the last thing in the
 * file, so if nothing valid follows, the reader stops and reports why ({@link #stopReason()}) and
 * where the valid prefix ends ({@link #lastGoodOffset()}), so recovery can truncate the tail. If a
 * valid frame does follow, the damage is real corruption: in <em>paranoid</em> mode the reader throws
 * {@link CorruptionException}; otherwise it skips to that frame, counts the skipped bytes
 * ({@link #skippedBytes()}) and keeps reading, so one damaged record never hides later ones.
 *
 * <p>Known limitation: if a payload itself contains bytes forming a valid frame (an application
 * storing log records as values, say), a torn write of that record can look like corruption.
 *
 * <p>The whole file is read into memory. That is fine because a log is never much larger than one
 * memtable. Not thread-safe.
 */
public final class LogReader {

    /** Why reading stopped. */
    public enum Stop {
        /** Every byte belonged to a valid record. */
        END_OF_FILE,
        /** Fewer than 8 bytes were left: a partial header. */
        TRUNCATED_HEADER,
        /** The header's length runs past the end of the file. */
        TRUNCATED_RECORD,
        /** The length exceeds {@link FramedRecord#MAX_PAYLOAD_BYTES}. */
        BAD_LENGTH,
        /** The record is complete but its checksum doesn't match. */
        BAD_CHECKSUM
    }

    private final byte[] data;
    private final String name;
    private final boolean paranoid;
    private int offset;
    private Stop stop;
    private long skippedBytes;

    /** Creates a reader over {@code data}, a whole log file named {@code name} (for error messages). */
    public LogReader(byte[] data, String name, boolean paranoid) {
        this.data = data;
        this.name = name;
        this.paranoid = paranoid;
    }

    /** Reads the whole log at {@code path} and returns a reader over it. */
    public static LogReader open(Env env, Path path, boolean paranoid) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (SequentialFile in = env.openSequential(path)) {
            ByteBuffer buf = ByteBuffer.allocate(64 * 1024);
            int n;
            while ((n = in.read(buf.clear())) >= 0) {
                out.write(buf.array(), 0, n);
            }
        }
        return new LogReader(out.toByteArray(), path.getFileName().toString(), paranoid);
    }

    /**
     * Returns the next record's payload, or {@code null} once reading has stopped (see
     * {@link #stopReason()}).
     *
     * @throws CorruptionException in paranoid mode, if a bad record is followed by a valid one
     */
    public byte[] next() throws CorruptionException {
        while (stop == null) {
            int remaining = data.length - offset;
            if (remaining == 0) {
                stop = Stop.END_OF_FILE;
                return null;
            }
            Stop problem;
            if (remaining < FramedRecord.HEADER_BYTES) {
                problem = Stop.TRUNCATED_HEADER;
            } else {
                long length = Integer.toUnsignedLong(Coding.getU32(data, offset + 4));
                if (length > FramedRecord.MAX_PAYLOAD_BYTES) {
                    problem = Stop.BAD_LENGTH;
                } else if (FramedRecord.HEADER_BYTES + length > remaining) {
                    problem = Stop.TRUNCATED_RECORD;
                } else if (!FramedRecord.checksumMatches(data, offset, (int) length)) {
                    problem = Stop.BAD_CHECKSUM;
                } else {
                    int start = offset + FramedRecord.HEADER_BYTES;
                    offset = start + (int) length;
                    return Arrays.copyOfRange(data, start, offset);
                }
            }
            int later = findValidFrame(offset + 1);
            if (later < 0) {
                stop = problem;
            } else if (paranoid) {
                stop = problem;
                throw new CorruptionException("%s: bad record (%s) at offset %d is followed by a valid record at offset %d"
                        .formatted(name, problem, offset, later));
            } else {
                skippedBytes += later - offset;
                offset = later;
            }
        }
        return null;
    }

    /** Returns how many corrupt bytes a non-paranoid reader skipped to reach later valid records. */
    public long skippedBytes() {
        return skippedBytes;
    }

    /** Returns why reading stopped, or {@code null} if it hasn't. */
    public Stop stopReason() {
        return stop;
    }

    /** Returns the offset just past the last valid record: the length of the log's valid prefix. */
    public long lastGoodOffset() {
        return offset;
    }

    private int findValidFrame(int from) {
        for (int i = from; i + FramedRecord.HEADER_BYTES <= data.length; i++) {
            if (FramedRecord.isValidAt(data, i, data.length)) {
                return i;
            }
        }
        return -1;
    }
}
