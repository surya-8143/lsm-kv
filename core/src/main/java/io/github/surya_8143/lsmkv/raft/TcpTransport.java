package io.github.surya_8143.lsmkv.raft;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Raft messages over TCP. Each frame is {@code | length u32 | payload |}, the payload a
 * {@link MessageCodec} message.
 *
 * <ul>
 *   <li><strong>Receiving:</strong> a listener on this node's Raft port; one reader thread per
 *       accepted connection. A malformed frame closes that connection; its sender reconnects.</li>
 *   <li><strong>Sending:</strong> one thread per peer, fed by a bounded queue, over a connection it
 *       opens itself (so a pair of nodes uses one connection each way). {@link #send} only offers to
 *       the queue: when it is full the message is dropped, which Raft tolerates, and the Raft thread
 *       never waits on the network.</li>
 *   <li><strong>Failures:</strong> a failed connect or write drops what is queued (Raft resends
 *       what still matters) and retries after a backoff that doubles from 50 ms to 1 s. A peer that
 *       stops reading leaves the writer blocked with the queue full; once that has lasted
 *       {@code stallTimeout}, the next send closes the connection, which unblocks the writer.</li>
 * </ul>
 *
 * <p>There is no authentication or encryption: the Raft port belongs on a trusted network.
 */
public final class TcpTransport implements Transport {

    private static final System.Logger LOG = System.getLogger(TcpTransport.class.getName());

    /** The largest frame accepted: room for the largest write batch the store takes, plus headers. */
    static final int MAX_FRAME_BYTES = FramedRecord.MAX_PAYLOAD_BYTES + (1 << 20);

    static final int QUEUE_CAPACITY = 4096;
    private static final long MIN_BACKOFF_MILLIS = 50;
    private static final long MAX_BACKOFF_MILLIS = 1000;
    private static final int CONNECT_TIMEOUT_MILLIS = 1000;
    private static final int BUFFER_BYTES = 64 * 1024;

    private final int id;
    private final ServerSocket listener;
    private final long stallNanos;
    private final Map<Integer, Peer> peers = new HashMap<>();
    private final Set<Socket> inbound = ConcurrentHashMap.newKeySet();
    private final List<Thread> threads = new ArrayList<>();
    private final AtomicLong dropped = new AtomicLong();
    private volatile Consumer<RaftMessage> receiver;
    private volatile boolean closed;
    private boolean started;

    private TcpTransport(int id, ServerSocket listener, Duration stallTimeout) {
        this.id = id;
        this.listener = listener;
        this.stallNanos = stallTimeout.toNanos();
    }

    /**
     * Binds this node's Raft port; {@link #addPeer} then names the other nodes, and {@link #start}
     * starts the threads. Port 0 picks a free port ({@link #localAddress()}).
     */
    public static TcpTransport bind(int id, InetSocketAddress address) throws IOException {
        return bind(id, address, Duration.ofSeconds(5));
    }

    static TcpTransport bind(int id, InetSocketAddress address, Duration stallTimeout) throws IOException {
        ServerSocket listener = new ServerSocket();
        try {
            listener.setReuseAddress(true);
            listener.bind(address, 64);
        } catch (IOException e) {
            listener.close();
            throw e;
        }
        return new TcpTransport(id, listener, stallTimeout);
    }

    /** The address the listener is bound to. */
    public InetSocketAddress localAddress() {
        return (InetSocketAddress) listener.getLocalSocketAddress();
    }

    /**
     * Names another node and its Raft address. Only before {@link #start}. An unresolved address is
     * looked up each time the transport connects.
     */
    public synchronized void addPeer(int peerId, InetSocketAddress address) {
        if (started) {
            throw new IllegalStateException("peers are fixed once started");
        }
        if (peerId == id || peers.containsKey(peerId)) {
            throw new IllegalArgumentException("peer " + peerId + " is this node or already added");
        }
        peers.put(peerId, new Peer(peerId, Objects.requireNonNull(address, "address")));
    }

    @Override
    public synchronized void start(Consumer<RaftMessage> receiver) {
        if (started || closed) {
            throw new IllegalStateException(started ? "already started" : "closed");
        }
        this.receiver = Objects.requireNonNull(receiver, "receiver");
        started = true;
        startThread(this::acceptLoop, "raft-" + id + "-accept");
        for (Peer p : peers.values()) {
            startThread(p::sendLoop, "raft-" + id + "-to-" + p.id);
        }
    }

    @Override
    public void send(RaftMessage message) {
        Peer p = peers.get(message.to());
        if (p == null || message.from() != id || closed) {
            dropped.incrementAndGet();
            return;
        }
        if (!p.queue.offer(message)) {
            dropped.incrementAndGet();
            if (System.nanoTime() - p.lastProgress > stallNanos) {
                LOG.log(System.Logger.Level.WARNING, "raft node {0}: peer {1} stopped reading; reconnecting", id, p.id);
                p.lastProgress = System.nanoTime();
                p.closeSocket();
            }
        }
    }

    /** How many messages were dropped: queue full, connection failed, or no such peer. */
    public long dropped() {
        return dropped.get();
    }

    @Override
    public void close() throws IOException {
        List<Thread> toJoin;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            toJoin = List.copyOf(threads);
        }
        listener.close();
        for (Peer p : peers.values()) {
            p.closeSocket();
        }
        for (Socket s : inbound) {
            closeQuietly(s);
        }
        for (Thread t : toJoin) {
            t.interrupt();
        }
        boolean interrupted = false;
        for (Thread t : toJoin) {
            while (t.isAlive()) {
                try {
                    t.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    // ---------------------------------------------------------------- receiving

    private void acceptLoop() {
        while (!closed) {
            Socket s;
            try {
                s = listener.accept();
            } catch (IOException e) {
                if (!closed) {
                    // Typically "too many open files": wait rather than spin.
                    LOG.log(System.Logger.Level.WARNING, "raft node " + id + ": accept failed", e);
                    sleepQuietly(MIN_BACKOFF_MILLIS);
                }
                continue;
            }
            inbound.add(s);
            if (!startThread(() -> readLoop(s), "raft-" + id + "-from-" + s.getRemoteSocketAddress())) {
                inbound.remove(s);
                closeQuietly(s);
            }
        }
    }

    private void readLoop(Socket s) {
        try (s) {
            s.setTcpNoDelay(true);
            DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream(), BUFFER_BYTES));
            while (!closed) {
                int length;
                try {
                    length = in.readInt();
                } catch (EOFException e) {
                    return;
                }
                if (length < 0 || length > MAX_FRAME_BYTES) {
                    throw new CorruptionException("frame of %d bytes (the limit is %d)"
                            .formatted(Integer.toUnsignedLong(length), MAX_FRAME_BYTES));
                }
                byte[] payload = new byte[length];
                in.readFully(payload);
                RaftMessage m = MessageCodec.decode(payload);
                if (m.to() != id || !peers.containsKey(m.from())) {
                    LOG.log(System.Logger.Level.DEBUG, "raft node {0}: dropping a message for {1} from {2}", id, m.to(), m.from());
                    continue;
                }
                receiver.accept(m);
            }
        } catch (IOException e) {
            if (!closed) {
                LOG.log(System.Logger.Level.DEBUG, "raft node " + id + ": closing an inbound connection", e);
            }
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "raft node " + id + ": closing an inbound connection after a bug", e);
        } finally {
            inbound.remove(s);
        }
    }

    // ---------------------------------------------------------------- sending

    private final class Peer {
        final int id;
        final InetSocketAddress address;
        final BlockingQueue<RaftMessage> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        volatile long lastProgress = System.nanoTime();
        private volatile Socket socket;
        private DataOutputStream out;

        Peer(int id, InetSocketAddress address) {
            this.id = id;
            this.address = address;
        }

        void sendLoop() {
            long backoff = MIN_BACKOFF_MILLIS;
            while (!closed) {
                RaftMessage first;
                try {
                    first = queue.take();
                } catch (InterruptedException e) {
                    continue; // close() interrupts; the loop condition decides.
                }
                try {
                    if (out == null) {
                        connect();
                    }
                    write(first);
                    for (RaftMessage m = queue.poll(); m != null; m = queue.poll()) {
                        write(m);
                    }
                    out.flush();
                    lastProgress = System.nanoTime();
                    backoff = MIN_BACKOFF_MILLIS;
                } catch (IOException e) {
                    disconnect();
                    if (closed) {
                        return;
                    }
                    LOG.log(System.Logger.Level.DEBUG, "raft node {0}: can''t reach peer {1} at {2}: {3}",
                            TcpTransport.this.id, id, address, e.toString());
                    dropped.addAndGet(1 + queue.size());
                    queue.clear();
                    sleepQuietly(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MILLIS);
                }
            }
            disconnect();
        }

        private void connect() throws IOException {
            Socket s = new Socket();
            socket = s;
            if (closed) {
                // close() may have looked at `socket` before it was set.
                throw new SocketException("transport closed");
            }
            s.setTcpNoDelay(true);
            // An unresolved address is looked up on every attempt, so a peer whose address changes is found.
            InetSocketAddress target = address.isUnresolved()
                    ? new InetSocketAddress(address.getHostString(), address.getPort()) : address;
            s.connect(target, CONNECT_TIMEOUT_MILLIS);
            out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream(), BUFFER_BYTES));
            lastProgress = System.nanoTime();
        }

        private void write(RaftMessage m) throws IOException {
            byte[] payload = MessageCodec.encode(m);
            out.writeInt(payload.length);
            out.write(payload);
            lastProgress = System.nanoTime();
        }

        /** Closes the connection, from any thread. A writer blocked on it fails, then reconnects. */
        void closeSocket() {
            Socket s = socket;
            if (s != null) {
                closeQuietly(s);
            }
        }

        /** The sender thread's side: closes the connection and forgets it. */
        private void disconnect() {
            closeSocket();
            socket = null;
            out = null;
        }
    }

    // ---------------------------------------------------------------- helpers

    /** Starts a daemon thread unless closed; returns whether it started. */
    private synchronized boolean startThread(Runnable body, String name) {
        if (closed) {
            return false;
        }
        Thread t = new Thread(() -> {
            try {
                body.run();
            } finally {
                forget(Thread.currentThread());
            }
        }, name);
        t.setDaemon(true);
        threads.add(t);
        t.start();
        return true;
    }

    private synchronized void forget(Thread t) {
        threads.remove(t);
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            // close() interrupts; the caller's loop checks `closed`.
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // Closing is best effort.
        }
    }
}
