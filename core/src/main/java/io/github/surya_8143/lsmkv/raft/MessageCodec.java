package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntries;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntriesResp;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVote;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVoteResp;
import io.github.surya_8143.lsmkv.util.VarInt;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * The bytes of a {@link RaftMessage} on the wire, big-endian:
 *
 * <pre>
 * message           : | type u8 | term u64 | from i32 | to i32 | body |
 * RequestVote       : | lastIndex u64 | lastTerm u64 | preVote u8 |
 * RequestVoteResp   : | granted u8 | preVote u8 |
 * AppendEntries     : | prevIndex u64 | prevTerm u64 | commit u64 | readCtx u64 | count u32 |
 *                     (term u64 | len varint | command) × count |
 * AppendEntriesResp : | success u8 | matchIndex u64 | rejectedIndex u64 | conflictIndex u64 |
 *                     conflictTerm u64 | readCtx u64 |
 * </pre>
 *
 * An entry's index isn't sent: the entries of an AppendEntries run from {@code prevIndex + 1}, so the
 * receiver numbers them and they can't disagree. Booleans are 0 or 1. Decoding checks every count and
 * length against the bytes there are, and that nothing follows the message.
 */
public final class MessageCodec {

    static final byte REQUEST_VOTE = 1;
    static final byte REQUEST_VOTE_RESP = 2;
    static final byte APPEND_ENTRIES = 3;
    static final byte APPEND_ENTRIES_RESP = 4;

    private static final int HEADER_BYTES = 1 + 8 + 4 + 4;

    private MessageCodec() {}

    /** Encodes a message. */
    public static byte[] encode(RaftMessage message) {
        long size = HEADER_BYTES + switch (message) {
            case RequestVote _ -> 8 + 8 + 1;
            case RequestVoteResp _ -> 1 + 1;
            case AppendEntries a -> {
                long body = 8 * 4 + 4;
                for (LogEntry e : a.entries()) {
                    body += 8 + VarInt.intSize(e.command().length) + e.command().length;
                }
                yield body;
            }
            case AppendEntriesResp _ -> 1 + 8 * 5;
        };
        if (size > Integer.MAX_VALUE - 16) {
            throw new IllegalArgumentException("message too large to encode: " + size + " bytes");
        }
        ByteBuffer out = ByteBuffer.allocate((int) size);
        switch (message) {
            case RequestVote rv -> {
                header(out, REQUEST_VOTE, rv);
                out.putLong(rv.lastIndex()).putLong(rv.lastTerm()).put(bool(rv.preVote()));
            }
            case RequestVoteResp r -> {
                header(out, REQUEST_VOTE_RESP, r);
                out.put(bool(r.granted())).put(bool(r.preVote()));
            }
            case AppendEntries a -> {
                header(out, APPEND_ENTRIES, a);
                out.putLong(a.prevIndex()).putLong(a.prevTerm()).putLong(a.commit()).putLong(a.readCtx());
                out.putInt(a.entries().size());
                long index = a.prevIndex();
                for (LogEntry e : a.entries()) {
                    if (e.index() != ++index) {
                        throw new IllegalArgumentException("entries of %s don't follow prevIndex %d".formatted(a, a.prevIndex()));
                    }
                    out.putLong(e.term());
                    VarInt.writeInt(out, e.command().length);
                    out.put(e.command());
                }
            }
            case AppendEntriesResp r -> {
                header(out, APPEND_ENTRIES_RESP, r);
                out.put(bool(r.success())).putLong(r.matchIndex()).putLong(r.rejectedIndex())
                        .putLong(r.conflictIndex()).putLong(r.conflictTerm()).putLong(r.readCtx());
            }
        }
        return out.array();
    }

    /**
     * Decodes a message.
     *
     * @throws CorruptionException if the bytes aren't exactly one valid encoded message
     */
    public static RaftMessage decode(byte[] bytes) throws CorruptionException {
        ByteBuffer in = ByteBuffer.wrap(bytes);
        try {
            byte type = in.get();
            long term = nonNegative(in.getLong(), "term");
            int from = in.getInt();
            int to = in.getInt();
            if (from < 0 || to < 0) {
                throw new CorruptionException("message: negative node id (from %d, to %d)".formatted(from, to));
            }
            RaftMessage m = switch (type) {
                case REQUEST_VOTE -> {
                    long lastIndex = nonNegative(in.getLong(), "lastIndex");
                    long lastTerm = nonNegative(in.getLong(), "lastTerm");
                    yield new RequestVote(term, from, to, lastIndex, lastTerm, bool(in.get()));
                }
                case REQUEST_VOTE_RESP -> {
                    boolean granted = bool(in.get());
                    yield new RequestVoteResp(term, from, to, granted, bool(in.get()));
                }
                case APPEND_ENTRIES -> decodeAppend(in, term, from, to);
                case APPEND_ENTRIES_RESP -> {
                    boolean success = bool(in.get());
                    long matchIndex = nonNegative(in.getLong(), "matchIndex");
                    long rejectedIndex = nonNegative(in.getLong(), "rejectedIndex");
                    long conflictIndex = nonNegative(in.getLong(), "conflictIndex");
                    long conflictTerm = nonNegative(in.getLong(), "conflictTerm");
                    yield new AppendEntriesResp(term, from, to, success, matchIndex, rejectedIndex, conflictIndex,
                            conflictTerm, in.getLong());
                }
                default -> throw new CorruptionException("message: unknown type " + type);
            };
            if (in.hasRemaining()) {
                throw new CorruptionException("message: %d bytes after the end".formatted(in.remaining()));
            }
            return m;
        } catch (BufferUnderflowException e) {
            throw new CorruptionException("message: truncated at %d bytes".formatted(bytes.length), e);
        } catch (IllegalArgumentException e) {
            throw new CorruptionException("message: " + e.getMessage(), e);
        }
    }

    private static AppendEntries decodeAppend(ByteBuffer in, long term, int from, int to) throws CorruptionException {
        long prevIndex = nonNegative(in.getLong(), "prevIndex");
        long prevTerm = nonNegative(in.getLong(), "prevTerm");
        long commit = nonNegative(in.getLong(), "commit");
        long readCtx = in.getLong();
        long count = Integer.toUnsignedLong(in.getInt());
        // An entry takes at least 9 bytes: its term and a one-byte length.
        if (count > in.remaining() / 9) {
            throw new CorruptionException("message: %d entries in %d bytes".formatted(count, in.remaining()));
        }
        List<LogEntry> entries = new ArrayList<>((int) count);
        for (int i = 0; i < count; i++) {
            long entryTerm = in.getLong();
            long length = Integer.toUnsignedLong(VarInt.readInt(in));
            if (length > in.remaining()) {
                throw new CorruptionException("message: entry %d is %d bytes, but only %d remain"
                        .formatted(i, length, in.remaining()));
            }
            byte[] command = new byte[(int) length];
            in.get(command);
            entries.add(new LogEntry(prevIndex + 1 + i, entryTerm, command));
        }
        return new AppendEntries(term, from, to, prevIndex, prevTerm, entries, commit, readCtx);
    }

    private static void header(ByteBuffer out, byte type, RaftMessage m) {
        out.put(type).putLong(m.term()).putInt(m.from()).putInt(m.to());
    }

    private static byte bool(boolean b) {
        return (byte) (b ? 1 : 0);
    }

    private static boolean bool(byte b) throws CorruptionException {
        return switch (b) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new CorruptionException("message: boolean byte " + b);
        };
    }

    private static long nonNegative(long value, String field) throws CorruptionException {
        if (value < 0) {
            throw new CorruptionException("message: negative " + field + ": " + value);
        }
        return value;
    }
}
