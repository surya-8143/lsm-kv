package io.github.surya_8143.lsmkv.server;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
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
 *
 * <p><strong>Cluster mode.</strong> Writes wait for the cluster's log and reads for a read barrier,
 * so their replies come later. Each command then takes a <em>slot</em> in a FIFO, and replies leave
 * from the head of the FIFO only, in the order the commands arrived. Commands are still sent on
 * without waiting (pipelining), with two rules that keep one client's commands in order:
 * <ul>
 *   <li>a read asks for its barrier at once but runs only when its slot reaches the head, after every
 *       earlier write of the connection has been applied, so a client reads its own writes;</li>
 *   <li>a write isn't sent on while an earlier read of the connection still waits, so the read can't
 *       see it (writes pipeline with writes, and reads with reads);</li>
 *   <li>any other command waiting behind a slot also runs when it reaches the head.</li>
 * </ul>
 * Completions arrive on other threads and are posted to the loop ({@link EventLoopServer#runOnLoop}).
 * At most {@value #MAX_PENDING_REPLIES} slots wait per connection; beyond that the connection stops
 * reading, as at the output soft limit.
 */
final class Connection {

    /** Read buffer size to start with; plenty for typical commands, since bulk payloads stream through. */
    static final int INITIAL_READ_BUFFER = 16 * 1024;

    /** The read buffer grows to this, so a full buffer always holds a complete line or a parse error. */
    static final int MAX_READ_BUFFER = RespParser.MAX_INLINE + 1024;

    /** In cluster mode, how many replies may wait for the cluster before the connection stops reading. */
    static final int MAX_PENDING_REPLIES = 1024;

    final SocketChannel channel;
    final SelectionKey key;
    final RespWriter out = new RespWriter();

    private final RespParser parser;
    private final CommandHandler handler;
    private final long softLimit;
    private final Cluster cluster;
    private final EventLoopServer server;
    private ByteBuffer in = ByteBuffer.allocate(INITIAL_READ_BUFFER);
    private final List<byte[][]> parsed = new ArrayList<>();
    private final ArrayDeque<byte[][]> queued = new ArrayDeque<>();
    private final ArrayDeque<Slot> slots = new ArrayDeque<>();
    private int waitingReads;
    private String protocolError;
    private boolean closing;
    private boolean closed;

    /**
     * A reply waiting its turn in cluster mode. Ready means it can leave once at the head: either its
     * reply bytes are known, or {@code run} is a command to execute then (a confirmed read, or a local
     * command that queued behind others).
     */
    private static final class Slot {
        byte[][] run;
        byte[] reply;
        boolean ready;
        boolean read;

        static Slot ready(byte[] reply) {
            Slot s = new Slot();
            s.reply = reply;
            s.ready = true;
            return s;
        }

        static Slot runAtHead(byte[][] args) {
            Slot s = new Slot();
            s.run = args;
            s.ready = true;
            return s;
        }
    }

    Connection(SocketChannel channel, SelectionKey key, RespParser parser, CommandHandler handler, long softLimit) {
        this(channel, key, parser, handler, softLimit, null, null);
    }

    Connection(SocketChannel channel, SelectionKey key, RespParser parser, CommandHandler handler, long softLimit,
               Cluster cluster, EventLoopServer server) {
        this.channel = channel;
        this.key = key;
        this.parser = parser;
        this.handler = handler;
        this.softLimit = softLimit;
        this.cluster = cluster;
        this.server = server;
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
     * In cluster mode, also sends out the replies at the head of the FIFO that are ready.
     */
    Ran runQueued() {
        if (cluster != null) {
            return runClustered();
        }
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

    private Ran runClustered() {
        drainSlots();
        while (!closing && !queued.isEmpty() && out.pending() < softLimit && slots.size() < MAX_PENDING_REPLIES
                && !writeWaitsForARead()) {
            dispatch(queued.poll());
            drainSlots();
        }
        boolean reportError = !closing && queued.isEmpty() && protocolError != null;
        if (reportError) {
            emit(WriteCommands.error("ERR Protocol error: " + protocolError));
            protocolError = null;
            closing = true;
            drainSlots();
        }
        return new Ran(false, reportError);
    }

    /** Starts one command in cluster mode: at once if it is local and nothing waits, else in a slot. */
    private void dispatch(byte[][] args) {
        switch (handler.kind(args)) {
            case LOCAL -> {
                if (isQuit(args[0])) {
                    // Nothing after QUIT may run, not even commands that would queue behind slots.
                    closing = true;
                    queued.clear();
                }
                if (slots.isEmpty()) {
                    if (handler.execute(args, out) == CommandHandler.Outcome.CLOSE) {
                        closing = true;
                        queued.clear();
                    }
                } else {
                    slots.add(Slot.runAtHead(args));
                }
            }
            case WRITE -> {
                byte[] error = handler.checkClusterWrite(args);
                if (error != null) {
                    emit(error);
                    return;
                }
                Slot slot = new Slot();
                slots.add(slot);
                cluster.write(args).whenComplete((reply, e) -> completeLater(slot, null, reply, e));
            }
            case READ -> {
                Slot slot = new Slot();
                slot.read = true;
                waitingReads++;
                slots.add(slot);
                cluster.readBarrier().whenComplete((error, e) -> completeLater(slot, args, error, e));
            }
        }
    }

    /**
     * Called on whatever thread completed the future: hands the result to the loop thread. A read
     * whose barrier passed ({@code run != null}, no error) runs when it reaches the head.
     */
    private void completeLater(Slot slot, byte[][] run, byte[] reply, Throwable e) {
        server.runOnLoop(() -> {
            if (e != null) {
                slot.reply = WriteCommands.error("ERR internal error: " + e);
            } else if (run != null && reply == null) {
                slot.run = run;
            } else {
                slot.reply = reply;
            }
            slot.ready = true;
            server.resume(this);
        });
    }

    /** Sends out the ready replies at the head of the FIFO, while the output has room. */
    private void drainSlots() {
        while (!slots.isEmpty() && slots.peek().ready && out.pending() < softLimit) {
            Slot s = slots.poll();
            if (s.read) {
                waitingReads--;
            }
            if (s.run != null) {
                if (handler.execute(s.run, out) == CommandHandler.Outcome.CLOSE) {
                    closing = true;
                    queued.clear();
                }
            } else {
                out.raw(s.reply);
            }
        }
    }

    /** Whether the next command is a write that must wait for an earlier read of this connection. */
    private boolean writeWaitsForARead() {
        return waitingReads > 0 && handler.kind(queued.peek()) == CommandHandler.Kind.WRITE;
    }

    private static boolean isQuit(byte[] name) {
        return name.length == 4 && new String(name, StandardCharsets.ISO_8859_1).equalsIgnoreCase("QUIT");
    }

    /** A reply that is known now: written at once if nothing waits before it, else queued in order. */
    private void emit(byte[] reply) {
        if (slots.isEmpty()) {
            out.raw(reply);
        } else {
            slots.add(Slot.ready(reply));
        }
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

    /** Whether there is work the loop should give this connection now that its output has room. */
    boolean canRunQueued() {
        if (out.pending() >= softLimit) {
            return false;
        }
        boolean headReady = !slots.isEmpty() && slots.peek().ready;
        return headReady || (!closing && !queued.isEmpty() && slots.size() < MAX_PENDING_REPLIES
                && (cluster == null || !writeWaitsForARead()));
    }

    /** Whether the connection is finished: told to close, nothing waits and everything is sent. */
    boolean done() {
        return closing && slots.isEmpty() && out.pending() == 0;
    }

    /** The selector interest this state implies: read only when nothing is queued and output has room. */
    int interestOps() {
        int ops = 0;
        if (!closing && protocolError == null && queued.isEmpty() && out.pending() < softLimit
                && slots.size() < MAX_PENDING_REPLIES) {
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
