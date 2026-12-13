package io.github.surya_8143.lsmkv.server;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Parses client commands in the Redis protocol (RESP2), incrementally, from a connection's read
 * buffer. One parser per connection; not thread-safe.
 *
 * <p>Two forms are accepted, as in Redis:
 * <ul>
 *   <li><strong>Arrays of bulk strings</strong>, what clients send:
 *       {@code *3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n}. Binary-safe.</li>
 *   <li><strong>Inline commands</strong>, what a person types into {@code telnet}: {@code SET k "a b"\n},
 *       split on spaces, with Redis's quoting rules ({@code \n \r \t \b \a \\ \" \xHH} inside double
 *       quotes, {@code \'} inside single quotes).</li>
 * </ul>
 *
 * <p><strong>Incremental.</strong> {@link #parse} consumes every complete command in the buffer and
 * leaves an incomplete header line in it for the next call (the caller compacts the buffer and reads
 * more). A bulk string's bytes are copied out as they arrive, so the read buffer never has to hold a
 * whole value: it only needs room for one line, at most {@link #MAX_INLINE} bytes. A partly received
 * array keeps its parsed arguments here between calls, so a command with many arguments isn't parsed
 * again from the start on every read.
 *
 * <p><strong>Limits</strong> (a client can't make the server allocate without bound): at most
 * {@link #MAX_ARGS} arguments, bulk strings of at most {@code maxBulkBytes}, lines of at most
 * {@link #MAX_INLINE} bytes. Memory follows the bytes received, not the sizes headers declare (see
 * {@link #PREALLOCATED_ARGS} and {@link #PREALLOCATED_BULK}). Anything malformed or over a limit throws {@link ProtocolError}; the
 * server replies {@code -ERR Protocol error: <message>} and closes the connection, as Redis does,
 * because after bad framing nothing that follows can be trusted.
 */
public final class RespParser {

    /** Most arguments one command may have (Redis's limit too). */
    public static final int MAX_ARGS = 1024 * 1024;

    /** Longest line (inline command or header) accepted, in bytes. */
    public static final int MAX_INLINE = 64 * 1024;

    /** Malformed input or a limit exceeded; the message is what follows {@code "Protocol error: "}. */
    public static final class ProtocolError extends Exception {
        private static final long serialVersionUID = 1L;

        ProtocolError(String message) {
            super(message);
        }
    }

    /**
     * Argument slots allocated when an array header arrives, however many it declares; more are added
     * as arguments arrive. Like Redis, so a 10-byte {@code *1048576} can't make the server allocate
     * megabytes per connection.
     */
    static final int PREALLOCATED_ARGS = 1024;

    /**
     * Bytes allocated when a bulk header arrives; the array doubles as the bytes come in. Memory then
     * follows what a client has actually sent, not what its headers claim.
     */
    static final int PREALLOCATED_BULK = 64 * 1024;

    private final int maxBulkBytes;

    // A partly received array: its declared size, its arguments so far, and the bulk string being filled.
    private byte[][] args;
    private int argTotal;
    private int argCount;
    private byte[] bulk;
    private int bulkLength;
    private int bulkFilled;
    private boolean bulkAwaitsCrlf;

    /** Creates a parser that accepts bulk strings of up to {@code maxBulkBytes}. */
    public RespParser(int maxBulkBytes) {
        if (maxBulkBytes < 0) {
            throw new IllegalArgumentException("maxBulkBytes must be at least 0");
        }
        this.maxBulkBytes = maxBulkBytes;
    }

    /**
     * Parses complete commands from {@code in} (in read mode) into {@code out}, consuming their bytes.
     * On return, {@code in} holds only the start of an incomplete line, if any.
     *
     * @throws ProtocolError if the input is malformed or exceeds a limit; the connection must be closed
     */
    public void parse(ByteBuffer in, List<byte[][]> out) throws ProtocolError {
        while (true) {
            if (args != null) {
                if (!continueArray(in)) {
                    return;
                }
                out.add(args);
                args = null;
                continue;
            }
            if (!in.hasRemaining()) {
                return;
            }
            if (in.get(in.position()) == '*') {
                int end = lineEnd(in, "too big multibulk count string");
                if (end < 0) {
                    return;
                }
                long n = parseNumber(in, in.position() + 1, end);
                in.position(end + 1);
                if (n == Long.MIN_VALUE || n > MAX_ARGS) {
                    throw new ProtocolError("invalid multibulk length");
                }
                if (n > 0) {
                    argTotal = (int) n;
                    args = new byte[Math.min(argTotal, PREALLOCATED_ARGS)][];
                    argCount = 0;
                }
                // *0 and *-1 are empty commands; Redis ignores them too.
            } else {
                int end = lineEnd(in, "too big inline request");
                if (end < 0) {
                    return;
                }
                byte[][] inline = splitInline(in, in.position(), end);
                in.position(end + 1);
                if (inline.length > 0) {
                    out.add(inline);
                }
            }
        }
    }

    /** Advances the array being received; returns true once all its arguments are in. */
    private boolean continueArray(ByteBuffer in) throws ProtocolError {
        while (argCount < argTotal) {
            if (bulk == null) {
                if (!in.hasRemaining()) {
                    return false;
                }
                byte first = in.get(in.position());
                if (first != '$') {
                    throw new ProtocolError("expected '$', got '" + (char) (first & 0xFF) + "'");
                }
                int end = lineEnd(in, "too big bulk count string");
                if (end < 0) {
                    return false;
                }
                long length = parseNumber(in, in.position() + 1, end);
                in.position(end + 1);
                if (length < 0 || length > maxBulkBytes) {
                    throw new ProtocolError("invalid bulk length");
                }
                bulkLength = (int) length;
                bulk = new byte[Math.min(bulkLength, PREALLOCATED_BULK)];
                bulkFilled = 0;
                bulkAwaitsCrlf = false;
            }
            if (!bulkAwaitsCrlf) {
                while (bulkFilled < bulkLength && in.hasRemaining()) {
                    if (bulkFilled == bulk.length) {
                        bulk = Arrays.copyOf(bulk, (int) Math.min(bulkLength, 2L * bulk.length));
                    }
                    int n = Math.min(in.remaining(), bulk.length - bulkFilled);
                    in.get(bulk, bulkFilled, n);
                    bulkFilled += n;
                }
                if (bulkFilled < bulkLength) {
                    return false;
                }
                bulkAwaitsCrlf = true;
            }
            if (in.remaining() < 2) {
                return false;
            }
            if (in.get() != '\r' || in.get() != '\n') {
                throw new ProtocolError("expected CRLF after a bulk string");
            }
            if (argCount == args.length) {
                args = Arrays.copyOf(args, (int) Math.min(argTotal, 2L * args.length));
            }
            args[argCount++] = bulk;
            bulk = null;
        }
        return true;
    }

    /**
     * Returns the index of the {@code \n} ending the line at the buffer's position, or -1 if it hasn't
     * arrived yet. Throws if the line is already longer than {@link #MAX_INLINE}.
     */
    private static int lineEnd(ByteBuffer in, String tooLong) throws ProtocolError {
        int limit = Math.min(in.limit(), in.position() + MAX_INLINE + 1);
        for (int i = in.position(); i < limit; i++) {
            if (in.get(i) == '\n') {
                return i;
            }
        }
        if (in.remaining() > MAX_INLINE) {
            throw new ProtocolError(tooLong);
        }
        return -1;
    }

    /**
     * Parses the decimal number in {@code [from, newline)}, which must end in {@code \r}; returns
     * {@code Long.MIN_VALUE} if it isn't one.
     */
    private static long parseNumber(ByteBuffer in, int from, int newline) {
        int end = newline;
        if (end > from && in.get(end - 1) == '\r') {
            end--;
        } else {
            return Long.MIN_VALUE;
        }
        boolean negative = from < end && in.get(from) == '-';
        int i = negative ? from + 1 : from;
        if (i == end || end - i > 18) {
            return Long.MIN_VALUE;
        }
        long value = 0;
        for (; i < end; i++) {
            int digit = in.get(i) - '0';
            if (digit < 0 || digit > 9) {
                return Long.MIN_VALUE;
            }
            value = value * 10 + digit;
        }
        return negative ? -value : value;
    }

    /** Splits an inline command line {@code [from, newline)} into arguments, Redis style. */
    private static byte[][] splitInline(ByteBuffer in, int from, int newline) throws ProtocolError {
        int end = newline > from && in.get(newline - 1) == '\r' ? newline - 1 : newline;
        List<byte[]> args = new ArrayList<>();
        int i = from;
        while (true) {
            while (i < end && isSpace(in.get(i))) {
                i++;
            }
            if (i >= end) {
                return args.toArray(new byte[0][]);
            }
            ByteArrayOutputStream arg = new ByteArrayOutputStream();
            byte quote = in.get(i) == '"' || in.get(i) == '\'' ? in.get(i) : 0;
            if (quote != 0) {
                i++;
                while (true) {
                    if (i >= end) {
                        throw new ProtocolError("unbalanced quotes in request");
                    }
                    byte b = in.get(i);
                    if (b == quote) {
                        i++;
                        if (i < end && !isSpace(in.get(i))) {
                            // A closing quote must be followed by a space or the end of the line.
                            throw new ProtocolError("unbalanced quotes in request");
                        }
                        break;
                    }
                    if (b == '\\' && i + 1 < end) {
                        byte next = in.get(i + 1);
                        if (quote == '"' && next == 'x' && i + 3 < end && hex(in.get(i + 2)) >= 0 && hex(in.get(i + 3)) >= 0) {
                            arg.write(hex(in.get(i + 2)) * 16 + hex(in.get(i + 3)));
                            i += 4;
                            continue;
                        }
                        if (quote == '"') {
                            arg.write(switch (next) {
                                case 'n' -> '\n';
                                case 'r' -> '\r';
                                case 't' -> '\t';
                                case 'b' -> '\b';
                                case 'a' -> 7;
                                default -> next;
                            });
                            i += 2;
                            continue;
                        }
                        if (next == '\'') {
                            arg.write('\'');
                            i += 2;
                            continue;
                        }
                    }
                    arg.write(b);
                    i++;
                }
            } else {
                while (i < end && !isSpace(in.get(i))) {
                    arg.write(in.get(i));
                    i++;
                }
            }
            args.add(arg.toByteArray());
        }
    }

    private static boolean isSpace(byte b) {
        return b == ' ' || b == '\t' || b == '\r' || b == '\n';
    }

    private static int hex(byte b) {
        if (b >= '0' && b <= '9') {
            return b - '0';
        }
        if (b >= 'a' && b <= 'f') {
            return b - 'a' + 10;
        }
        if (b >= 'A' && b <= 'F') {
            return b - 'A' + 10;
        }
        return -1;
    }
}
