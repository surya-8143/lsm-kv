package io.github.surya_8143.lsmkv.version;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.SequentialFile;
import io.github.surya_8143.lsmkv.env.WritableFile;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.util.ByteArrayBuilder;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.util.VarInt;
import io.github.surya_8143.lsmkv.version.VersionEdit.LeveledFile;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Reads and writes the MANIFEST: one framed record holding a full {@link ManifestState}.
 *
 * <pre>
 *   | version u32 | nextFile u64 | logNumber u64 | levels u8 |
 *   | compactPointer × levels (len varint, 0 = none | key) |
 *   | fileCount u32 | (level u8 | number u64 | size u64 | entries u64 | smallest (varint+bytes) | largest (varint+bytes)) × fileCount |
 * </pre>
 *
 * <p><strong>Atomic replacement.</strong> {@link #write} writes {@code MANIFEST.tmp}, fsyncs it,
 * fsyncs the directory, renames it over {@code MANIFEST} (an atomic rename) and fsyncs the directory
 * again. A crash before the rename leaves the old MANIFEST in effect plus a stray temp file, which
 * recovery deletes; a crash after it leaves the new one. Readers never see a half-written MANIFEST.
 *
 * <p>The first directory sync makes the directory entries of every table the new MANIFEST names
 * (a flush's or compaction's brand-new outputs) durable <em>before</em> the rename can be: fsyncing a
 * file persists its bytes but not, on Linux, its name. Without it, a power loss right after the
 * rename could leave a durable MANIFEST naming tables that vanished ({@code PowerLossCompactionTest}).
 * RocksDB likewise fsyncs the output directory before it commits a flush or compaction. The second
 * sync makes the rename itself durable before the caller deletes the files it replaced.
 *
 * <p>LevelDB instead appends each edit to a growing manifest log. Rewriting a snapshot is simpler
 * and cheap while the manifest is a few kilobytes, which it is for stores of up to a few thousand
 * tables.
 */
public final class Manifest {

    /** The current format version. */
    public static final int FORMAT_VERSION = 1;

    private Manifest() {}

    /** Encodes {@code state} as one framed record. */
    public static byte[] encode(ManifestState state) {
        ByteArrayBuilder out = new ByteArrayBuilder(256);
        out.appendU32(FORMAT_VERSION).appendU64(state.nextFileNumber()).appendU64(state.logNumber()).appendU8(state.levels());
        for (byte[] pointer : state.compactPointers()) {
            if (pointer == null) {
                out.appendVarInt(0);
            } else {
                out.appendVarInt(pointer.length).append(pointer);
            }
        }
        out.appendU32(state.files().size());
        for (LeveledFile lf : state.files()) {
            FileMeta f = lf.file();
            out.appendU8(lf.level()).appendU64(f.number()).appendU64(f.size()).appendU64(f.entries())
                    .appendVarInt(f.smallest().length).append(f.smallest())
                    .appendVarInt(f.largest().length).append(f.largest());
        }
        return FramedRecord.encode(out.toByteArray());
    }

    /**
     * Decodes {@link #encode}'s output.
     *
     * @throws CorruptionException if the frame fails its checksum or the contents are malformed
     */
    public static ManifestState decode(byte[] bytes) throws CorruptionException {
        ByteBuffer in = ByteBuffer.wrap(FramedRecord.decode(bytes));
        try {
            int version = in.getInt();
            if (version != FORMAT_VERSION) {
                throw new CorruptionException("unsupported MANIFEST format version " + version);
            }
            long nextFile = in.getLong();
            long logNumber = in.getLong();
            int levels = in.get() & 0xFF;
            byte[][] pointers = new byte[levels][];
            for (int i = 0; i < levels; i++) {
                byte[] key = readBytes(in);
                pointers[i] = key.length == 0 ? null : key;
            }
            long count = Integer.toUnsignedLong(in.getInt());
            List<LeveledFile> files = new ArrayList<>();
            for (long i = 0; i < count; i++) {
                int level = in.get() & 0xFF;
                if (level >= levels) {
                    throw new CorruptionException("MANIFEST file on level %d of %d".formatted(level, levels));
                }
                long number = in.getLong();
                long size = in.getLong();
                long entries = in.getLong();
                byte[] smallest = readBytes(in);
                byte[] largest = readBytes(in);
                try {
                    files.add(new LeveledFile(level, new FileMeta(number, size, smallest, largest, entries)));
                } catch (IllegalArgumentException e) {
                    throw new CorruptionException("MANIFEST entry for file " + number + ": " + e.getMessage(), e);
                }
            }
            if (in.hasRemaining()) {
                throw new CorruptionException("%d trailing bytes in the MANIFEST".formatted(in.remaining()));
            }
            return new ManifestState(nextFile, logNumber, levels, pointers, files);
        } catch (BufferUnderflowException e) {
            throw new CorruptionException("MANIFEST is truncated", e);
        }
    }

    /** Atomically replaces the MANIFEST in {@code dir} with {@code state}; see the class comment. */
    public static void write(Env env, Path dir, ManifestState state) throws IOException {
        Path tmp = FileNames.manifestTmp(dir);
        try (WritableFile file = env.newWritableFile(tmp)) {
            file.append(encode(state));
            file.sync();
        }
        env.syncDir(dir);
        CrashPoints.hit("manifest.after-tmp-write");
        env.rename(tmp, FileNames.manifest(dir));
        env.syncDir(dir);
    }

    /** Reads the MANIFEST in {@code dir}, or returns empty if there is none. */
    public static Optional<ManifestState> read(Env env, Path dir) throws IOException {
        Path path = FileNames.manifest(dir);
        if (!env.exists(path)) {
            return Optional.empty();
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (SequentialFile in = env.openSequential(path)) {
            ByteBuffer buf = ByteBuffer.allocate(8192);
            int n;
            while ((n = in.read(buf.clear())) >= 0) {
                out.write(buf.array(), 0, n);
            }
        }
        try {
            return Optional.of(decode(out.toByteArray()));
        } catch (CorruptionException e) {
            throw new CorruptionException("MANIFEST in " + dir + ": " + e.getMessage(), e);
        }
    }

    private static byte[] readBytes(ByteBuffer in) throws CorruptionException {
        int length = VarInt.readInt(in);
        if (length < 0 || length > in.remaining()) {
            throw new CorruptionException("MANIFEST length %d runs past the end".formatted(length));
        }
        byte[] bytes = new byte[length];
        in.get(bytes);
        return bytes;
    }
}
