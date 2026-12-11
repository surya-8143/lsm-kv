package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.SplittableRandom;

/**
 * The victim process of the crash tests. Opens the store in {@code args[0]} with
 * {@link SyncPolicy#EVERY_WRITE}, prints {@code READY}, then writes {@code key(i) → value(i)} for
 * {@code i = args[1], args[1]+1, ...}, printing {@code ACK i} after each put returns, until it is
 * killed or a crash point halts it.
 *
 * <p>An {@code ACK} line means the store acknowledged that write, so it must survive any crash. Lines
 * go to an autoflushing stream over the raw stdout descriptor, so nothing printed is lost when the
 * process dies.
 */
public final class CrashWriterMain {

    /** The options the writer and the verifier both use. */
    public static final Options OPTIONS = Options.forTesting().toBuilder().syncPolicy(SyncPolicy.EVERY_WRITE).build();

    private CrashWriterMain() {}

    /** Entry point: {@code CrashWriterMain <dir> <first index>}. */
    public static void main(String[] args) throws IOException {
        PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
        Path dir = Path.of(args[0]);
        long first = Long.parseLong(args[1]);
        try (LsmStore store = LsmStore.open(dir, OPTIONS)) {
            out.println("READY");
            for (long i = first; i < first + 1_000_000; i++) {
                store.put(key(i), value(i));
                out.println("ACK " + i);
            }
        }
    }

    /** The key written at step {@code i}; zero-padded so key order is numeric order. */
    public static byte[] key(long i) {
        return Bytes.utf8("key-%010d".formatted(i));
    }

    /** The value written at step {@code i}: 0-2048 pseudo-random bytes determined by {@code i}. */
    public static byte[] value(long i) {
        SplittableRandom random = new SplittableRandom(i * 0x9E37_79B9_7F4A_7C15L);
        byte[] value = new byte[random.nextInt(2049)];
        random.nextBytes(value);
        return value;
    }

    /** Parses the index back out of a {@link #key(long)}, or returns -1 if it isn't one. */
    public static long indexOf(byte[] key) {
        String s = Bytes.string(key);
        return s.matches("key-\\d{10}") ? Long.parseLong(s.substring(4)) : -1;
    }
}
