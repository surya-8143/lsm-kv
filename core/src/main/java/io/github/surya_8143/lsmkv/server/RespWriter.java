package io.github.surya_8143.lsmkv.server;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * A connection's outgoing bytes: replies are encoded in the Redis protocol (RESP2) and appended
 * here, and the event loop writes them to the socket as fast as the client takes them. One per
 * connection; not thread-safe.
 *
 * <p>Writing is two steps, because a non-blocking socket may take only part of what's pending:
 * {@link #outgoing()} exposes the unsent bytes, and {@link #consumed} drops what the socket took. The
 * buffer grows as replies pile up and is compacted as they drain; {@link #pending()} is what the
 * server's backpressure checks.
 */
public final class RespWriter {

    private static final byte[] CRLF = {'\r', '\n'};
    private static final byte[] NULL_BULK = "$-1\r\n".getBytes(StandardCharsets.US_ASCII);

    private byte[] buf = new byte[4096];
    private int start;
    private int end;

    /** {@code +text}: a status reply. CR and LF become spaces, since they would end the reply early. */
    public void simpleString(String text) {
        line('+', text);
    }

    /** {@code -message}: an error reply, e.g. {@code "ERR unknown command 'x'"}. */
    public void error(String message) {
        line('-', message);
    }

    /** {@code :n}: an integer reply. */
    public void integer(long n) {
        header(':', n);
    }

    /** {@code $len\r\nbytes}: a binary-safe bulk string. */
    public void bulk(byte[] value) {
        header('$', value.length);
        append(value, 0, value.length);
        append(CRLF, 0, 2);
    }

    /** {@code $-1}: the null bulk string, e.g. {@code GET} of a missing key. */
    public void nullBulk() {
        append(NULL_BULK, 0, NULL_BULK.length);
    }

    /** Appends a reply that is already RESP-encoded, such as one a cluster node made when applying a command. */
    public void raw(byte[] encoded) {
        append(encoded, 0, encoded.length);
    }

    /** {@code *n}: the start of an array; the caller then writes its {@code n} elements. */
    public void arrayHeader(int n) {
        header('*', n);
    }

    /** Returns how many bytes are waiting to be sent. */
    public int pending() {
        return end - start;
    }

    /**
     * Returns the unsent bytes as a buffer in read mode. It's a view that a later append may
     * invalidate, so call this again after appending; report what was sent with {@link #consumed}.
     */
    public ByteBuffer outgoing() {
        return ByteBuffer.wrap(buf, start, end - start);
    }

    /** Drops the first {@code n} pending bytes, which the socket has taken. */
    public void consumed(int n) {
        if (n < 0 || n > pending()) {
            throw new IllegalArgumentException("consumed %d of %d pending bytes".formatted(n, pending()));
        }
        start += n;
        if (start == end) {
            start = 0;
            end = 0;
        }
    }

    private void line(char type, String text) {
        byte[] bytes = text.replace('\r', ' ').replace('\n', ' ').getBytes(StandardCharsets.UTF_8);
        ensure(bytes.length + 3);
        buf[end++] = (byte) type;
        append(bytes, 0, bytes.length);
        append(CRLF, 0, 2);
    }

    private void header(char type, long n) {
        ensure(23);
        buf[end++] = (byte) type;
        byte[] digits = Long.toString(n).getBytes(StandardCharsets.US_ASCII);
        append(digits, 0, digits.length);
        append(CRLF, 0, 2);
    }

    private void append(byte[] bytes, int offset, int length) {
        ensure(length);
        System.arraycopy(bytes, offset, buf, end, length);
        end += length;
    }

    /** Makes room for {@code length} more bytes: first by moving the unsent bytes to the front, then by growing. */
    private void ensure(int length) {
        if (end + length <= buf.length) {
            return;
        }
        if (start > 0) {
            System.arraycopy(buf, start, buf, 0, end - start);
            end -= start;
            start = 0;
            if (end + length <= buf.length) {
                return;
            }
        }
        long needed = (long) end + length;
        if (needed > Integer.MAX_VALUE - 16) {
            throw new IllegalStateException("reply buffer would exceed 2 GiB");
        }
        buf = Arrays.copyOf(buf, (int) Math.max(needed, Math.min(Integer.MAX_VALUE - 16, (long) buf.length * 2)));
    }
}
