package io.github.surya_8143.lsmkv.server;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * One client on the event loop: its socket, read buffer, parser, queued commands and unsent replies.
 * Used only by the event loop thread.
 *
 * <p><strong>Flow control.</strong> Commands run in the order they arrive. Before each one the
 * connection checks how much reply output is still unsent: at the soft limit it stops, keeping the
 * rest of the parsed commands queued, and stops reading from the socket. A client that pipelines
 * requests but never reads its replies therefore holds at most about the soft limit of server memory
 * (plus one reply and one read buffer). The server closes a connection whose unsent output passes the
 * hard limit, which only a single enormous reply can cause.
 */
final class Connection {

    /** Read buffer size to start with; plenty for typical commands, since bulk payloads stream through. */
    static final int INITIAL_READ_BUFFER = 16 * 1024;

    /** The read buffer grows to this, so a full buffer always holds a complete line or a parse error. */
    static final int MAX_READ_BUFFER = RespParser.MAX_INLINE + 1024;

    final SocketChannel channel;
    final SelectionKey key;
    final RespWriter out = new RespWriter();

    private final RespParser parser;
    private final CommandHandler handler;
    private final long softLimit;
    private ByteBuffer in = ByteBuffer.allocate(INITIAL_READ_BUFFER);
    private final List<byte[][]> parsed = new ArrayList<>();
    private final ArrayDeque<byte[][]> queued = new ArrayDeque<>();
    private String protocolError;
    private boolean closing;
    private boolean closed;

    Connection(SocketChannel channel, SelectionKey key, RespParser parser, CommandHandler handler, long softLimit) {
        this.channel = channel;
        this.key = key;
        this.parser = parser;
        this.handler = handler;
        this.softLimit = softLimit;
    }

    /** The result of running commands. */
    record Ran(boolean wrote, boolean protocolError) {
        static final Ran NOTHING = new Ran(false, false);
    }

    /**
     * Reads what the socket has, parses it and runs the commands that fit under the soft limit.
     * End of stream means the client is done: the connection closes once its output is sent.
     */
    Ran onReadable() throws IOException {
        int n = channel.read(in);
        if (n < 0) {
            closing = true;
            return Ran.NOTHING;
        }
        in.flip();
        try {
            parser.parse(in, parsed);
        } catch (RespParser.ProtocolError e) {
            protocolError = e.getMessage();
        }
        in.compact();
        if (in.position() == in.capacity() && protocolError == null) {
            // Only a line longer than the buffer stalls the parser; grow so it fits or overflows the limit.
            assert in.capacity() < MAX_READ_BUFFER;
            ByteBuffer bigger = ByteBuffer.allocate(Math.min(MAX_READ_BUFFER, in.capacity() * 2));
            in.flip();
            bigger.put(in);
            in = bigger;
        }
        queued.addAll(parsed);
        parsed.clear();
        return runQueued();
    }

    /**
     * Runs queued commands in order until the queue empties, the output reaches the soft limit or a
     * command closes the connection. A protocol error is reported once every command before it has run.
     */
    Ran runQueued() {
        boolean wrote = false;
        while (!closing && !queued.isEmpty() && out.pending() < softLimit) {
            switch (handler.execute(queued.poll(), out)) {
                case WROTE -> wrote = true;
                case CLOSE -> {
                    closing = true;
                    queued.clear();
                }
                case READ -> { }
            }
        }
        boolean reportError = !closing && queued.isEmpty() && protocolError != null;
        if (reportError) {
            out.error("ERR Protocol error: " + protocolError);
            protocolError = null;
            closing = true;
        }
        return new Ran(wrote, reportError);
    }

    /** Writes pending output until the socket stops taking it. */
    void flush() throws IOException {
        while (out.pending() > 0) {
            int n = channel.write(out.outgoing());
            out.consumed(n);
            if (n == 0) {
                return;
            }
        }
    }

    /** Whether queued commands are waiting and the output has room for them. */
    boolean canRunQueued() {
        return !closing && !queued.isEmpty() && out.pending() < softLimit;
    }

    /** Whether the connection is finished: told to close and everything is sent. */
    boolean done() {
        return closing && out.pending() == 0;
    }

    /** The selector interest this state implies: read only when nothing is queued and output has room. */
    int interestOps() {
        int ops = 0;
        if (!closing && protocolError == null && queued.isEmpty() && out.pending() < softLimit) {
            ops |= SelectionKey.OP_READ;
        }
        if (out.pending() > 0) {
            ops |= SelectionKey.OP_WRITE;
        }
        return ops;
    }

    boolean markClosed() {
        boolean wasOpen = !closed;
        closed = true;
        return wasOpen;
    }

    boolean isClosed() {
        return closed;
    }

    int queuedCommands() {
        return queued.size();
    }
}
