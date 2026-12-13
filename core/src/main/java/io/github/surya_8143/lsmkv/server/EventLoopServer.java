package io.github.surya_8143.lsmkv.server;

import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A Redis-protocol server over a {@link KvStore}: one thread, one {@link Selector}, non-blocking
 * sockets, the design Redis itself uses.
 *
 * <p><strong>A round</strong> of the loop:
 * <ol>
 *   <li>wait for sockets to become ready (or not at all, if a connection has queued commands it can
 *       now run);</li>
 *   <li>accept new connections; for each readable connection, read once, parse every complete
 *       command and run them in order, appending replies to its output buffer;</li>
 *   <li>in {@code always} mode, if any command in the round wrote to the store, fsync the log once;</li>
 *   <li>write every connection's pending replies, as far as each socket takes them, and register for
 *       {@code OP_WRITE} only where some remain.</li>
 * </ol>
 * No reply leaves before step 4, so in {@code always} mode no client sees an acknowledgement, or a
 * value written by another client, before it is durable; one fsync covers every write of the round
 * (group commit at the server level, as Redis does for {@code appendfsync always}). The store is
 * then opened with no sync policy of its own. If that fsync fails the server stops without sending the
 * round's replies, as Redis exits: an unsynced write must not be acknowledged.
 *
 * <p>Commands run on the loop thread, so a slow store call (a stalled write, a cold read) delays
 * every client: the price of the single-threaded design, which in exchange needs no locking and makes
 * each command atomic with respect to the others. See {@link Connection} for backpressure.
 *
 * <p><strong>In cluster mode</strong> ({@link #bindCluster}) writes go through a {@link Cluster}, which
 * applies them to the store on its own thread, and reads wait for its read barrier. Their replies
 * complete on other threads, which post them back with {@link #runOnLoop}; a round runs the posted
 * tasks after the ready sockets. The store then belongs to the cluster node, which closes it.
 */
public final class EventLoopServer implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(EventLoopServer.class.getName());
    private static final int BACKLOG = 511;
    private static final int MAX_ACCEPTS_PER_ROUND = 256;

    private final KvStore store;
    private final ServerConfig config;
    private final ServerStats stats = new ServerStats();
    private final Selector selector;
    private final ServerSocketChannel listener;
    private final int port;
    private final CommandHandler handler;
    private final int maxBulkBytes;
    private final Thread loop;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Cluster cluster;
    private final boolean ownsStore;
    private final ConcurrentLinkedQueue<Runnable> tasks = new ConcurrentLinkedQueue<>();

    // Loop-thread state.
    private final Set<Connection> dirty = new LinkedHashSet<>();
    private final List<Connection> runnable = new ArrayList<>();
    private boolean wroteThisRound;
    private volatile Throwable failure;

    private EventLoopServer(KvStore store, ServerConfig config, Cluster cluster) throws IOException {
        this.store = store;
        this.config = config;
        this.cluster = cluster;
        this.ownsStore = cluster == null;
        Options options = config.storeOptions();
        this.maxBulkBytes = Math.max(options.maxKeySize(), options.maxValueSize()) + 1024;
        Selector sel = Selector.open();
        ServerSocketChannel ch = null;
        try {
            ch = ServerSocketChannel.open();
            ch.bind(new InetSocketAddress(config.bind(), config.port()), BACKLOG);
            ch.configureBlocking(false);
            ch.register(sel, SelectionKey.OP_ACCEPT);
        } catch (IOException | RuntimeException e) {
            if (ch != null) {
                ch.close();
            }
            sel.close();
            throw e;
        }
        this.selector = sel;
        this.listener = ch;
        this.port = ((InetSocketAddress) ch.getLocalAddress()).getPort();
        this.handler = new CommandHandler(store, stats, config.fsync(), port, config.outputHardLimit(), cluster);
        this.loop = new Thread(this::run, "lsmkv-server");
    }

    /**
     * Opens the store in {@code config.dir()} and serves it.
     *
     * @throws IOException if the store can't be opened or the address can't be bound
     */
    public static EventLoopServer start(ServerConfig config) throws IOException {
        LsmStore store = LsmStore.open(config.dir(), config.storeOptions());
        try {
            return start(store, config);
        } catch (IOException | RuntimeException e) {
            try {
                store.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    /**
     * Serves {@code store}, which the server owns from now on and closes when it stops. In
     * {@code always} mode the store must have been opened with {@code SyncPolicy.NONE}
     * ({@link ServerConfig#storeOptions()}), since the server does the syncing.
     *
     * @throws IOException if the address can't be bound; the store is then still the caller's
     */
    public static EventLoopServer start(KvStore store, ServerConfig config) throws IOException {
        EventLoopServer server = new EventLoopServer(Objects.requireNonNull(store, "store"), config, null);
        server.serve();
        return server;
    }

    /**
     * Binds the address for a cluster node without serving yet, so the node can learn its port first;
     * {@link #serve()} starts. Writes go through {@code cluster}; the store stays the caller's.
     */
    public static EventLoopServer bindCluster(KvStore store, ServerConfig config, Cluster cluster) throws IOException {
        return new EventLoopServer(Objects.requireNonNull(store, "store"), config,
                Objects.requireNonNull(cluster, "cluster"));
    }

    /** Starts serving (once). */
    public void serve() {
        loop.start();
        LOG.log(System.Logger.Level.INFO, "Serving {0} on {1}:{2,number,#} ({3})",
                config.dir(), config.bind(), port, cluster == null ? "fsync " + config.fsync() : "cluster mode");
    }

    /**
     * Runs {@code task} on the loop thread soon, from any thread: how replies completed elsewhere get
     * back to their connections.
     */
    void runOnLoop(Runnable task) {
        tasks.add(task);
        try {
            selector.wakeup();
        } catch (RuntimeException closing) {
            // The server is stopping; the task won't run.
        }
    }

    /** After a posted reply completed: lets the connection send what is ready and run more commands. */
    void resume(Connection c) {
        if (!c.isClosed()) {
            ran(c, c.runQueued());
        }
    }

    /** The port actually bound (useful with port 0). */
    public int port() {
        return port;
    }

    /** The server's counters. */
    public ServerStats stats() {
        return stats;
    }

    /** Whether the loop is still serving. */
    public boolean isRunning() {
        return loop.isAlive();
    }

    /** What stopped the loop on its own (a failed group-commit fsync, an unexpected error), if anything. */
    public Throwable failure() {
        return failure;
    }

    /** Blocks until the loop has stopped and (unless a cluster node owns it) the store is closed. */
    public void awaitTermination() throws InterruptedException {
        loop.join();
    }

    /**
     * Stops serving: wakes the loop, which closes every connection and the listening socket, then
     * closes the store unless a cluster node owns it. Waits for all that unless called from the loop
     * itself. Idempotent.
     */
    public void stop() {
        if (running.getAndSet(false)) {
            try {
                selector.wakeup();
            } catch (RuntimeException closing) {
                // The loop is already closing the selector on its way out.
            }
        }
        if (Thread.currentThread() != loop) {
            boolean interrupted = false;
            while (loop.isAlive()) {
                try {
                    loop.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Same as {@link #stop()}. */
    @Override
    public void close() {
        stop();
    }

    private void run() {
        try {
            while (running.get()) {
                if (runnable.isEmpty() && tasks.isEmpty()) {
                    selector.select();
                } else {
                    selector.selectNow();
                }
                handleReadyKeys();
                for (Runnable task = tasks.poll(); task != null; task = tasks.poll()) {
                    task.run();
                }
                runUnblockedConnections();
                if (!commitRound()) {
                    break;
                }
                flushDirtyConnections();
            }
        } catch (Throwable t) {
            failure = t;
            LOG.log(System.Logger.Level.ERROR, "Server loop failed; stopping", t);
        } finally {
            shutDown();
        }
    }

    private void handleReadyKeys() {
        Set<SelectionKey> ready = selector.selectedKeys();
        for (SelectionKey key : ready) {
            if (!key.isValid()) {
                continue;
            }
            if (key.isAcceptable()) {
                acceptAll();
                continue;
            }
            Connection c = (Connection) key.attachment();
            try {
                if (key.isReadable()) {
                    ran(c, c.onReadable());
                }
                if (key.isValid() && key.isWritable()) {
                    dirty.add(c);
                }
            } catch (IOException e) {
                LOG.log(System.Logger.Level.DEBUG, "Closing a connection after an I/O error", e);
                close(c);
            }
        }
        ready.clear();
    }

    private void acceptAll() {
        for (int i = 0; i < MAX_ACCEPTS_PER_ROUND; i++) {
            SocketChannel ch;
            try {
                ch = listener.accept();
            } catch (IOException e) {
                // Typically "too many open files": leave the rest in the backlog for a later round.
                LOG.log(System.Logger.Level.WARNING, "accept failed", e);
                return;
            }
            if (ch == null) {
                return;
            }
            try {
                ch.configureBlocking(false);
                ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
                SelectionKey key = ch.register(selector, SelectionKey.OP_READ);
                key.attach(new Connection(ch, key, new RespParser(maxBulkBytes), handler, config.outputSoftLimit(),
                        cluster, this));
                stats.connectionOpened();
            } catch (IOException e) {
                LOG.log(System.Logger.Level.DEBUG, "Dropping a connection that failed to set up", e);
                try {
                    ch.close();
                } catch (IOException ignored) {
                    // Nothing more to do for it.
                }
            }
        }
    }

    /** Runs the commands of connections whose output drained below the soft limit last round. */
    private void runUnblockedConnections() {
        for (Connection c : runnable) {
            if (!c.isClosed()) {
                ran(c, c.runQueued());
            }
        }
        runnable.clear();
    }

    private void ran(Connection c, Connection.Ran ran) {
        wroteThisRound |= ran.wrote();
        if (ran.protocolError()) {
            stats.protocolError();
        }
        dirty.add(c);
    }

    /**
     * In {@code always} mode, makes the round's writes durable before any reply is sent. Returns false
     * if that failed and the server must stop.
     */
    private boolean commitRound() {
        if (!wroteThisRound || config.fsync() != ServerConfig.Fsync.ALWAYS) {
            wroteThisRound = false;
            return true;
        }
        wroteThisRound = false;
        try {
            store.syncWal();
            stats.walSyncRound();
            return true;
        } catch (IOException | RuntimeException e) {
            failure = e;
            LOG.log(System.Logger.Level.ERROR,
                    "fsync failed in fsync=always mode; stopping without acknowledging this round's writes", e);
            dirty.clear();
            return false;
        }
    }

    private void flushDirtyConnections() {
        for (Connection c : dirty) {
            if (c.isClosed()) {
                continue;
            }
            try {
                c.flush();
            } catch (IOException e) {
                LOG.log(System.Logger.Level.DEBUG, "Closing a connection after a failed write", e);
                close(c);
                continue;
            }
            if (c.out.pending() > config.outputHardLimit()) {
                LOG.log(System.Logger.Level.WARNING, "Closing a client with {0} bytes of unread replies (limit {1})",
                        c.out.pending(), config.outputHardLimit());
                stats.closedForOutput();
                close(c);
            } else if (c.done()) {
                close(c);
            } else {
                if (c.canRunQueued()) {
                    runnable.add(c);
                }
                c.key.interestOps(c.interestOps());
            }
        }
        dirty.clear();
    }

    private void close(Connection c) {
        if (!c.markClosed()) {
            return;
        }
        c.key.cancel();
        try {
            c.channel.close();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.DEBUG, "Error closing a connection", e);
        }
        stats.connectionClosed();
    }

    private void shutDown() {
        running.set(false);
        for (SelectionKey key : selector.keys()) {
            if (key.attachment() instanceof Connection c) {
                close(c);
            }
        }
        try {
            listener.close();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "Error closing the listening socket", e);
        }
        try {
            selector.close();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "Error closing the selector", e);
        }
        if (ownsStore) {
            try {
                store.close();
            } catch (IOException | RuntimeException e) {
                if (failure == null) {
                    failure = e;
                }
                LOG.log(System.Logger.Level.ERROR, "Error closing the store", e);
            }
        }
        LOG.log(System.Logger.Level.INFO, "Server on port {0,number,#} stopped", port);
    }
}
