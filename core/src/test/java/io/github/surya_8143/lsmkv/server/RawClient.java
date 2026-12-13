package io.github.surya_8143.lsmkv.server;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** A blocking socket client speaking raw RESP, for tests that need exact bytes on the wire. */
final class RawClient implements AutoCloseable {

    /** An error reply ({@code -...}), as {@link #readReply()} returns it. */
    record ErrorReply(String message) {}

    final Socket socket;
    private final InputStream in;
    private final OutputStream out;

    RawClient(int port) throws IOException {
        this(port, 0);
    }

    /** Connects; a positive {@code receiveBuffer} shrinks the socket's receive buffer (and TCP window). */
    RawClient(int port, int receiveBuffer) throws IOException {
        socket = new Socket();
        if (receiveBuffer > 0) {
            socket.setReceiveBufferSize(receiveBuffer);
        }
        socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
        socket.setSoTimeout(30_000);
        socket.setTcpNoDelay(true);
        in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
        out = socket.getOutputStream();
    }

    /** Encodes a command the way clients do: an array of bulk strings. */
    static byte[] command(String... args) {
        byte[][] bytes = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            bytes[i] = args[i].getBytes(StandardCharsets.ISO_8859_1);
        }
        return command(bytes);
    }

    static byte[] command(byte[]... args) {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        wire.writeBytes(("*" + args.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        for (byte[] arg : args) {
            wire.writeBytes(("$" + arg.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            wire.writeBytes(arg);
            wire.writeBytes(new byte[] {'\r', '\n'});
        }
        return wire.toByteArray();
    }

    void send(byte[] bytes) throws IOException {
        out.write(bytes);
        out.flush();
    }

    void send(String text) throws IOException {
        send(text.getBytes(StandardCharsets.ISO_8859_1));
    }

    /**
     * Reads one reply: a {@code String} for {@code +}, an {@link ErrorReply} for {@code -}, a
     * {@code Long} for {@code :}, a {@code byte[]} or null for {@code $}, a {@code List} for {@code *}.
     */
    Object readReply() throws IOException {
        int type = in.read();
        if (type < 0) {
            throw new EOFException("connection closed before a reply");
        }
        String line = readLine();
        return switch (type) {
            case '+' -> line;
            case '-' -> new ErrorReply(line);
            case ':' -> Long.parseLong(line);
            case '$' -> {
                int n = Integer.parseInt(line);
                if (n < 0) {
                    yield null;
                }
                byte[] value = in.readNBytes(n);
                if (value.length < n || in.read() != '\r' || in.read() != '\n') {
                    throw new EOFException("truncated bulk string");
                }
                yield value;
            }
            case '*' -> {
                int n = Integer.parseInt(line);
                List<Object> items = new ArrayList<>(Math.max(n, 0));
                for (int i = 0; i < n; i++) {
                    items.add(readReply());
                }
                yield items;
            }
            default -> throw new IOException("unexpected reply type '" + (char) type + "'");
        };
    }

    /** Reads up to the next CRLF and returns the line without it. */
    String readLine() throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("connection closed mid-line: " + sb);
            }
            if (b == '\r') {
                if (in.read() != '\n') {
                    throw new IOException("CR without LF after: " + sb);
                }
                return sb.toString();
            }
            sb.append((char) b);
        }
    }

    /** Whether the server has closed the connection (reading returns end of stream or a reset). */
    boolean closedByServer() throws IOException {
        try {
            return in.read() < 0;
        } catch (SocketException reset) {
            return true;
        }
    }

    /** Reads and discards until the server closes the connection; returns how many bytes came first. */
    long drainUntilClosed() throws IOException {
        long total = 0;
        byte[] buf = new byte[64 * 1024];
        try {
            for (int n; (n = in.read(buf)) >= 0; ) {
                total += n;
            }
        } catch (SocketException reset) {
            // A reset is a close too.
        }
        return total;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
