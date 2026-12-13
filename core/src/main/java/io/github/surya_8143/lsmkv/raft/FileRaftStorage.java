package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.SequentialFile;
import io.github.surya_8143.lsmkv.env.WritableFile;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.wal.LogReader;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * {@link RaftStorage} in two files under one directory, written through an {@link Env}:
 * <ul>
 *   <li>{@code hardstate}: one framed record {@code | term u64 | votedFor i32 | commit u64 |}. A new
 *       one is written to {@code hardstate.tmp}, synced, renamed over the old one, and the directory
 *       is synced, the same way the MANIFEST is replaced. A crash leaves the old or the new one, never
 *       a mix.
 *   <li>{@code log}: one framed record {@code | index u64 | term u64 | command |} per entry, in index
 *       order. The file offset of every record is kept in memory, so removing a log suffix is a
 *       truncation of the file at that entry's offset.
 * </ul>
 *
 * <p>{@link #save} follows the {@link RaftStorage} order: truncate the log (durably), append the new
 * entries and sync, then replace the hard state. Each step is durable before the next starts, so a
 * crash at any point leaves a hard state whose commit index lies within the log.
 *
 * <p>Opening checks everything: the hard state's checksum, every log record's checksum, that entries
 * run 1, 2, 3, ... with terms that never decrease, and that the commit index lies within the log. A
 * torn last record, from a crash while it was written, is cut off. A damaged record with valid ones
 * after it is real corruption and fails the open, as does any other check.
 *
 * <p>If a write fails, the storage refuses all further saves: what reached the disk is unknown until
 * it is reopened and checked. The log is read into memory only by {@link #entries()}, which a node
 * calls once when it starts. Methods are synchronized.
 */
public final class FileRaftStorage implements RaftStorage, Closeable {

    static final String HARD_STATE = "hardstate";
    static final String HARD_STATE_TMP = "hardstate.tmp";
    static final String LOG = "log";
    static final String LOCK = "LOCK";

    private static final int HARD_STATE_BYTES = 20;
    private static final int ENTRY_HEADER_BYTES = 16;

    private final Env env;
    private final Path dir;
    private final Path logPath;
    private final DirLock lock;
    private WritableFile log;
    private HardState hardState;
    /** Entry {@code i} (1-based) starts at {@code offsets[i - 1]} and has term {@code terms[i - 1]}. */
    private long[] offsets;
    private long[] terms;
    private int count;
    private IOException failure;
    private boolean closed;

    private FileRaftStorage(Env env, Path dir, DirLock lock) {
        this.env = env;
        this.dir = dir;
        this.logPath = dir.resolve(LOG);
        this.lock = lock;
    }

    /**
     * Opens the storage in {@code dir}, creating the directory and an empty log if they don't exist.
     *
     * @throws CorruptionException if a file fails a checksum or the files contradict each other
     * @throws IOException if another storage holds {@code dir}, or on an I/O error
     */
    public static FileRaftStorage open(Env env, Path dir) throws IOException {
        if (!env.exists(dir)) {
            env.createDirs(dir);
            if (dir.toAbsolutePath().getParent() != null) {
                env.syncDir(dir.toAbsolutePath().getParent());
            }
        }
        DirLock lock = env.lock(dir.resolve(LOCK));
        FileRaftStorage storage = new FileRaftStorage(env, dir, lock);
        try {
            storage.load();
            return storage;
        } catch (IOException | RuntimeException e) {
            storage.closeQuietly();
            throw e;
        }
    }

    private void load() throws IOException {
        env.delete(dir.resolve(HARD_STATE_TMP));
        hardState = readHardState();
        offsets = new long[16];
        terms = new long[16];
        if (!env.exists(logPath)) {
            env.newWritableFile(logPath).close();
            env.syncDir(dir);
        }
        LogReader reader = LogReader.open(env, logPath, true);
        long offset = 0;
        for (byte[] payload = reader.next(); payload != null; payload = reader.next()) {
            LogEntry e = decodeEntry(payload);
            long previousTerm = count == 0 ? 0 : terms[count - 1];
            if (e.index() != count + 1) {
                throw new CorruptionException("%s: entry at index %d follows index %d".formatted(LOG, e.index(), count));
            }
            if (e.term() < previousTerm) {
                throw new CorruptionException("%s: entry %d has term %d, lower than the term %d before it"
                        .formatted(LOG, e.index(), e.term(), previousTerm));
            }
            add(offset, e.term());
            offset += FramedRecord.HEADER_BYTES + payload.length;
        }
        if (reader.stopReason() != LogReader.Stop.END_OF_FILE) {
            // A torn tail: the last record was being written when the process or machine died.
            env.truncate(logPath, reader.lastGoodOffset());
        }
        if (hardState.commit() > count) {
            throw new CorruptionException("%s: commit %d is past the log's last index %d"
                    .formatted(HARD_STATE, hardState.commit(), count));
        }
        log = env.openAppendable(logPath);
    }

    private HardState readHardState() throws IOException {
        Path path = dir.resolve(HARD_STATE);
        if (!env.exists(path)) {
            return HardState.EMPTY;
        }
        byte[] payload;
        try {
            payload = FramedRecord.decode(readAll(path));
        } catch (CorruptionException e) {
            throw new CorruptionException(HARD_STATE + ": " + e.getMessage(), e);
        }
        if (payload.length != HARD_STATE_BYTES) {
            throw new CorruptionException("%s: %d bytes, expected %d".formatted(HARD_STATE, payload.length, HARD_STATE_BYTES));
        }
        try {
            return new HardState(Coding.getU64(payload, 0), Coding.getU32(payload, 8), Coding.getU64(payload, 12));
        } catch (IllegalArgumentException e) {
            throw new CorruptionException(HARD_STATE + ": " + e.getMessage(), e);
        }
    }

    // ---------------------------------------------------------------- RaftStorage

    @Override
    public synchronized HardState hardState() {
        return hardState;
    }

    /** Reads every entry from the log file. */
    @Override
    public synchronized List<LogEntry> entries() {
        try {
            LogReader reader = LogReader.open(env, logPath, true);
            List<LogEntry> entries = new ArrayList<>(count);
            for (byte[] payload = reader.next(); payload != null && entries.size() < count; payload = reader.next()) {
                entries.add(decodeEntry(payload));
            }
            if (entries.size() != count) {
                throw new CorruptionException("%s: read %d entries, expected %d".formatted(LOG, entries.size(), count));
            }
            return entries;
        } catch (IOException e) {
            throw new UncheckedIOException("reading the raft log failed", e);
        }
    }

    /** The index of the last entry, 0 if the log is empty. */
    public synchronized long lastIndex() {
        return count;
    }

    @Override
    public synchronized void save(HardState newState, long truncateFrom, List<LogEntry> newEntries) {
        if (closed) {
            throw new IllegalStateException("raft storage is closed");
        }
        if (failure != null) {
            throw new IllegalStateException("raft storage failed earlier and must be reopened", failure);
        }
        long end = count;
        if (truncateFrom != 0) {
            if (truncateFrom < 1 || truncateFrom > end + 1) {
                throw new IllegalArgumentException("truncate from %d outside [1, %d]".formatted(truncateFrom, end + 1));
            }
            end = truncateFrom - 1;
        }
        long previousTerm = end == 0 ? 0 : terms[(int) end - 1];
        for (LogEntry e : newEntries) {
            if (e.index() != end + 1 || e.term() < previousTerm) {
                throw new IllegalArgumentException("entry %s does not continue the log at index %d, term %d"
                        .formatted(e, end, previousTerm));
            }
            end++;
            previousTerm = e.term();
        }
        long commit = (newState != null ? newState : hardState).commit();
        if (commit > end) {
            throw new IllegalArgumentException("commit %d is past the log's end %d".formatted(commit, end));
        }
        try {
            if (truncateFrom != 0 && truncateFrom <= count) {
                truncate((int) truncateFrom - 1);
            }
            if (!newEntries.isEmpty()) {
                append(newEntries);
            }
            if (newState != null && !newState.equals(hardState)) {
                writeHardState(newState);
                hardState = newState;
            }
        } catch (IOException e) {
            failure = e;
            throw new UncheckedIOException("raft storage write failed in " + dir, e);
        }
    }

    /** Keeps the first {@code keep} entries: the file is cut durably at the next entry's offset. */
    private void truncate(int keep) throws IOException {
        log.close();
        env.truncate(logPath, offsets[keep]);
        count = keep;
        log = env.openAppendable(logPath);
    }

    private void append(List<LogEntry> entries) throws IOException {
        ByteArrayOutputStream batch = new ByteArrayOutputStream();
        long[] starts = new long[entries.size()];
        long start = log.size();
        for (int i = 0; i < entries.size(); i++) {
            starts[i] = start + batch.size();
            batch.writeBytes(FramedRecord.encode(encodeEntry(entries.get(i))));
        }
        log.append(batch.toByteArray());
        log.sync();
        for (int i = 0; i < entries.size(); i++) {
            add(starts[i], entries.get(i).term());
        }
    }

    private void writeHardState(HardState hs) throws IOException {
        byte[] payload = new byte[HARD_STATE_BYTES];
        Coding.putU64(payload, 0, hs.term());
        Coding.putU32(payload, 8, hs.votedFor());
        Coding.putU64(payload, 12, hs.commit());
        Path tmp = dir.resolve(HARD_STATE_TMP);
        try (WritableFile out = env.newWritableFile(tmp)) {
            out.append(FramedRecord.encode(payload));
            out.sync();
        }
        env.rename(tmp, dir.resolve(HARD_STATE));
        env.syncDir(dir);
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (log != null) {
                log.close();
            }
        } finally {
            lock.close();
        }
    }

    private void closeQuietly() {
        try {
            close();
        } catch (IOException ignored) {
            // The open already failed; that is the error worth reporting.
        }
    }

    // ---------------------------------------------------------------- encoding

    private void add(long offset, long term) {
        if (count == offsets.length) {
            offsets = Arrays.copyOf(offsets, count * 2);
            terms = Arrays.copyOf(terms, count * 2);
        }
        offsets[count] = offset;
        terms[count] = term;
        count++;
    }

    private static byte[] encodeEntry(LogEntry e) {
        byte[] payload = new byte[ENTRY_HEADER_BYTES + e.command().length];
        Coding.putU64(payload, 0, e.index());
        Coding.putU64(payload, 8, e.term());
        System.arraycopy(e.command(), 0, payload, ENTRY_HEADER_BYTES, e.command().length);
        return payload;
    }

    private static LogEntry decodeEntry(byte[] payload) throws CorruptionException {
        if (payload.length < ENTRY_HEADER_BYTES) {
            throw new CorruptionException("%s: a %d-byte record is too short for an entry".formatted(LOG, payload.length));
        }
        try {
            return new LogEntry(Coding.getU64(payload, 0), Coding.getU64(payload, 8),
                    Arrays.copyOfRange(payload, ENTRY_HEADER_BYTES, payload.length));
        } catch (IllegalArgumentException e) {
            throw new CorruptionException(LOG + ": " + e.getMessage(), e);
        }
    }

    private byte[] readAll(Path path) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (SequentialFile in = env.openSequential(path)) {
            ByteBuffer buf = ByteBuffer.allocate(4096);
            int n;
            while ((n = in.read(buf.clear())) >= 0) {
                out.write(buf.array(), 0, n);
            }
        }
        return out.toByteArray();
    }
}
