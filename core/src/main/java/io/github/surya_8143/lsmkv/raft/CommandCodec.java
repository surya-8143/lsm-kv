package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.util.VarInt;
import java.nio.ByteBuffer;

/**
 * The bytes of a client command in a Raft log entry: {@code | argc u32 | (len varint | bytes) × argc |},
 * big-endian, with no trailing bytes. A command has at least one argument, its name, so an empty
 * entry is never a command: it is a leader's no-op (see {@link LogEntry#isNoop()}).
 *
 * <p>The arguments are the ones the client sent, so the log holds exactly what was asked, and every
 * node runs the same thing when it applies the entry.
 */
public final class CommandCodec {

    private CommandCodec() {}

    /**
     * Encodes a command.
     *
     * @throws IllegalArgumentException if there are no arguments, or the command can't fit in an array
     */
    public static byte[] encode(byte[][] args) {
        if (args.length == 0) {
            throw new IllegalArgumentException("a command needs at least one argument");
        }
        long size = Integer.BYTES;
        for (byte[] arg : args) {
            size += VarInt.intSize(arg.length) + (long) arg.length;
        }
        if (size > Integer.MAX_VALUE - 16) {
            throw new IllegalArgumentException("command is too large to encode: " + size + " bytes");
        }
        ByteBuffer out = ByteBuffer.allocate((int) size);
        out.putInt(args.length);
        for (byte[] arg : args) {
            VarInt.writeInt(out, arg.length);
            out.put(arg);
        }
        return out.array();
    }

    /**
     * Decodes a command, checking every count and length against the bytes there are before
     * allocating anything.
     *
     * @throws CorruptionException if the bytes aren't exactly one encoded command
     */
    public static byte[][] decode(byte[] command) throws CorruptionException {
        ByteBuffer in = ByteBuffer.wrap(command);
        if (in.remaining() < Integer.BYTES) {
            throw new CorruptionException("command: %d bytes, too short for the argument count".formatted(command.length));
        }
        long argc = Integer.toUnsignedLong(in.getInt());
        // Every argument takes at least one byte, for its length.
        if (argc == 0 || argc > in.remaining()) {
            throw new CorruptionException("command: %d arguments in %d bytes".formatted(argc, in.remaining()));
        }
        byte[][] args = new byte[(int) argc][];
        for (int i = 0; i < args.length; i++) {
            long length = Integer.toUnsignedLong(VarInt.readInt(in));
            if (length > in.remaining()) {
                throw new CorruptionException("command: argument %d is %d bytes, but only %d remain"
                        .formatted(i, length, in.remaining()));
            }
            args[i] = new byte[(int) length];
            in.get(args[i]);
        }
        if (in.hasRemaining()) {
            throw new CorruptionException("command: %d bytes after the last argument".formatted(in.remaining()));
        }
        return args;
    }
}
