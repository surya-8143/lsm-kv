package io.github.surya_8143.lsmkv.server;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Executes Redis commands against a {@link KvStore} and writes their RESP replies.
 *
 * <table>
 *   <caption>Commands (names are case-insensitive)</caption>
 *   <tr><th>Command</th><th>Reply</th></tr>
 *   <tr><td>{@code PING [msg]}</td><td>{@code +PONG}, or {@code msg} as a bulk string</td></tr>
 *   <tr><td>{@code ECHO msg}</td><td>{@code msg}</td></tr>
 *   <tr><td>{@code GET k}</td><td>the value, or null</td></tr>
 *   <tr><td>{@code SET k v [NX|XX]}</td><td>{@code +OK}, or null if the NX/XX condition fails; TTL
 *       options are refused</td></tr>
 *   <tr><td>{@code DEL k...}</td><td>how many of the (distinct) keys existed; they are deleted in one
 *       atomic batch</td></tr>
 *   <tr><td>{@code EXISTS k...}</td><td>how many of the keys exist, a repeated key counting each
 *       time, as in Redis</td></tr>
 *   <tr><td>{@code MGET k...}</td><td>an array of values and nulls; refused if the values would pass
 *       the reply limit</td></tr>
 *   <tr><td>{@code MSET k v [k v ...]}</td><td>{@code +OK}, after one atomic batch</td></tr>
 *   <tr><td>{@code RANGE start end [LIMIT n]}</td><td>a flat array {@code k1 v1 k2 v2 ...} of the
 *       keys with {@code start <= key < end} in key order; {@code -} is an unbounded start and
 *       {@code +} an unbounded end; at most {@code n} pairs (1,000 by default, 100,000 at most), and
 *       fewer if the reply reaches the reply limit first (a client pages on from the last key)</td></tr>
 *   <tr><td>{@code INFO [section ...]}</td><td>{@code server}, {@code stats} and {@code storage}
 *       sections (and {@code cluster} in cluster mode) as a bulk string</td></tr>
 *   <tr><td>{@code COMMAND ...}</td><td>an empty array, so {@code redis-cli} starts cleanly</td></tr>
 *   <tr><td>{@code CONFIG GET p ...}</td><td>{@code save ""} and {@code appendonly yes} for those
 *       names, which {@code redis-benchmark} asks for; nothing for others</td></tr>
 *   <tr><td>{@code CLIENT SETNAME|SETINFO ...}</td><td>{@code +OK} without effect (Jedis sends
 *       {@code SETINFO} on connect); {@code CLIENT GETNAME} replies null</td></tr>
 *   <tr><td>{@code QUIT}</td><td>{@code +OK}, then the connection closes</td></tr>
 * </table>
 *
 * <p>Anything else replies {@code -ERR unknown command '<name>'}. Arity errors, bad options and store
 * errors ({@link IllegalArgumentException} for an empty or oversized key or value, {@link IOException}
 * from the disk) reply with an error and leave the connection open; so does any other exception,
 * which is logged, so one bad request can't take the server down. Every store call happens before
 * the first byte of a reply is written, so a failure can't leave half a reply behind.
 *
 * <p><strong>The reply limit</strong> ({@code maxReplyBytes}, the server's hard output limit) bounds
 * the memory one command can make the server allocate: without it, {@code RANGE - + LIMIT 100000}
 * over 1 MiB values would try to build a 100 GB reply.
 *
 * <p><strong>In cluster mode</strong> ({@link Cluster}) the connection sends writes through the
 * cluster's log ({@link #kind} tells it which commands are writes, and {@link #checkClusterWrite}
 * checks them first) and runs reads here once the cluster confirms them. Keys starting with a zero
 * byte are the node's own bookkeeping: reads refuse them, {@code RANGE} starts after them, and
 * {@code INFO} adds a {@code cluster} section.
 *
 * <p>Not thread-safe: the event loop calls it from its one thread, which also makes the
 * read-then-write commands ({@code SET NX/XX}, {@code DEL}) atomic with respect to other clients.
 */
public final class CommandHandler {

    /** What the event loop must do after a command. */
    public enum Outcome {
        /** Nothing was written to the store. */
        READ,
        /** The store changed: in {@code always} mode the reply must wait for the round's fsync. */
        WROTE,
        /** Send the reply, then close the connection ({@code QUIT}). */
        CLOSE
    }

    /** How a command runs in cluster mode. */
    public enum Kind {
        /** Runs here at once: {@code PING}, {@code INFO} and the like. */
        LOCAL,
        /** Runs here once the cluster confirms a linearizable read. */
        READ,
        /** Goes through the cluster's log. */
        WRITE
    }

    /** {@code RANGE}'s pair limit when none is given. */
    public static final int DEFAULT_RANGE_LIMIT = 1_000;
    /** The largest {@code LIMIT} {@code RANGE} accepts, bounding one reply's memory. */
    public static final int MAX_RANGE_LIMIT = 100_000;

    private static final System.Logger LOG = System.getLogger(CommandHandler.class.getName());
    private static final int MAX_NAME_IN_ERROR = 128;
    private static final String RESERVED = "ERR keys starting with a zero byte are reserved in cluster mode";
    private static final byte[] FIRST_USER_KEY = {1};
    private static final String VERSION =
            Objects.requireNonNullElse(CommandHandler.class.getPackage().getImplementationVersion(), "dev");

    private final KvStore store;
    private final ServerStats serverStats;
    private final ServerConfig.Fsync fsync;
    private final int port;
    private final long maxReplyBytes;
    private final Cluster cluster;

    /**
     * Creates a handler over {@code store}.
     *
     * @param serverStats counters {@code INFO} reports; this handler counts commands in them
     * @param fsync the durability mode, for {@code INFO}
     * @param port the port actually bound, for {@code INFO}
     * @param maxReplyBytes the most key and value bytes one {@code MGET} or {@code RANGE} reply may carry
     */
    public CommandHandler(KvStore store, ServerStats serverStats, ServerConfig.Fsync fsync, int port,
                          long maxReplyBytes) {
        this(store, serverStats, fsync, port, maxReplyBytes, null);
    }

    /**
     * Creates a handler for a cluster node, or for a single node if {@code cluster} is null.
     *
     * @param store the node's replica, which only the cluster's log writes to
     */
    public CommandHandler(KvStore store, ServerStats serverStats, ServerConfig.Fsync fsync, int port,
                          long maxReplyBytes, Cluster cluster) {
        this.cluster = cluster;
        this.store = Objects.requireNonNull(store, "store");
        this.serverStats = Objects.requireNonNull(serverStats, "serverStats");
        this.fsync = Objects.requireNonNull(fsync, "fsync");
        this.port = port;
        if (maxReplyBytes <= 0) {
            throw new IllegalArgumentException("maxReplyBytes must be positive");
        }
        this.maxReplyBytes = maxReplyBytes;
    }

    /** A reply error: the message is sent as-is, starting with its code ({@code ERR}). */
    private static final class CommandError extends Exception {
        private static final long serialVersionUID = 1L;

        CommandError(String message) {
            super(message, null, false, false);
        }
    }

    /** Which way a command runs in cluster mode. */
    public Kind kind(byte[][] args) {
        return switch (commandName(args[0])) {
            case "SET", "DEL", "MSET" -> Kind.WRITE;
            case "GET", "MGET", "EXISTS", "RANGE" -> Kind.READ;
            default -> Kind.LOCAL;
        };
    }

    /**
     * Counts a write command in cluster mode and checks it before it goes to the cluster.
     *
     * @return null if it can be replicated, else the error reply
     */
    public byte[] checkClusterWrite(byte[][] args) {
        serverStats.commandProcessed();
        String error = WriteCommands.check(args, true);
        return error == null ? null : WriteCommands.error(error);
    }

    /**
     * Executes one command and appends its reply to {@code out}.
     *
     * @param args the command name followed by its arguments; at least one element
     */
    public Outcome execute(byte[][] args, RespWriter out) {
        serverStats.commandProcessed();
        String name = commandName(args[0]);
        try {
            return switch (name) {
                case "GET" -> get(args, out);
                case "SET", "DEL", "MSET" -> {
                    if (cluster != null) {
                        throw new IllegalStateException("a write must go through the cluster's log");
                    }
                    yield write(args, out);
                }
                case "EXISTS" -> exists(args, out);
                case "MGET" -> mget(args, out);
                case "RANGE" -> range(args, out);
                case "PING" -> ping(args, out);
                case "ECHO" -> echo(args, out);
                case "INFO" -> info(args, out);
                case "COMMAND" -> {
                    out.arrayHeader(0);
                    yield Outcome.READ;
                }
                case "CONFIG" -> config(args, out);
                case "CLIENT" -> client(args, out);
                case "QUIT" -> {
                    out.simpleString("OK");
                    yield Outcome.CLOSE;
                }
                default -> throw new CommandError("ERR unknown command '" + printable(args[0]) + "'");
            };
        } catch (CommandError e) {
            out.error(e.getMessage());
        } catch (UncheckedIOException e) {
            out.error("ERR storage error: " + e.getCause().getMessage());
        } catch (IllegalArgumentException | IllegalStateException e) {
            out.error("ERR " + e.getMessage());
        } catch (IOException e) {
            out.error("ERR storage error: " + e.getMessage());
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.ERROR, "Command " + name + " failed unexpectedly", e);
            out.error("ERR internal error: " + e);
        }
        return Outcome.READ;
    }

    private Outcome get(byte[][] args, RespWriter out) throws IOException, CommandError {
        arity(args, 2, 2);
        checkKey(args[1]);
        byte[] value = store.get(args[1]);
        if (value == null) {
            out.nullBulk();
        } else {
            out.bulk(value);
        }
        return Outcome.READ;
    }

    /** SET, DEL and MSET, through {@link WriteCommands}, which cluster mode shares. */
    private Outcome write(byte[][] args, RespWriter out) throws IOException, CommandError {
        String error = WriteCommands.check(args, false);
        if (error != null) {
            throw new CommandError(error);
        }
        WriteCommands.Effect effect = WriteCommands.run(store, args);
        if (effect.batch().isEmpty()) {
            out.raw(effect.reply());
            return Outcome.READ;
        }
        store.write(effect.batch());
        out.raw(effect.reply());
        return Outcome.WROTE;
    }

    private Outcome exists(byte[][] args, RespWriter out) throws IOException, CommandError {
        arity(args, 2, Integer.MAX_VALUE);
        checkKeys(args);
        int count = 0;
        for (int i = 1; i < args.length; i++) {
            if (store.get(args[i]) != null) {
                count++;
            }
        }
        out.integer(count);
        return Outcome.READ;
    }

    private Outcome mget(byte[][] args, RespWriter out) throws IOException, CommandError {
        arity(args, 2, Integer.MAX_VALUE);
        checkKeys(args);
        byte[][] values = new byte[args.length - 1][];
        long bytes = 0;
        for (int i = 1; i < args.length; i++) {
            values[i - 1] = store.get(args[i]);
            bytes += values[i - 1] == null ? 0 : values[i - 1].length;
            if (bytes > maxReplyBytes) {
                throw new CommandError("ERR MGET reply would exceed " + maxReplyBytes + " bytes; ask for fewer keys");
            }
        }
        out.arrayHeader(values.length);
        for (byte[] value : values) {
            if (value == null) {
                out.nullBulk();
            } else {
                out.bulk(value);
            }
        }
        return Outcome.READ;
    }

    private Outcome range(byte[][] args, RespWriter out) throws IOException, CommandError {
        if (args.length != 3 && args.length != 5) {
            throw wrongArity(args);
        }
        int limit = DEFAULT_RANGE_LIMIT;
        if (args.length == 5) {
            if (!upper(args[3]).equals("LIMIT")) {
                throw syntaxError();
            }
            long n = parseLong(args[4]);
            if (n < 0 || n > MAX_RANGE_LIMIT) {
                throw new CommandError("ERR LIMIT must be between 0 and " + MAX_RANGE_LIMIT);
            }
            limit = (int) n;
        }
        byte[] start = isSingle(args[1], '-') ? null : args[1];
        byte[] end = isSingle(args[2], '+') ? null : args[2];
        if (cluster != null && (start == null || start.length == 0 || start[0] == 0)) {
            start = FIRST_USER_KEY; // past the reserved keys
        }
        List<KvEntry> entries = new ArrayList<>(Math.min(limit, 64));
        long bytes = 0;
        if (limit > 0 && (start == null || end == null || Bytes.compare(start, end) < 0)) {
            try (KvIterator it = store.scan(start, end)) {
                // Always at least one pair, so a client paging on from the last key makes progress.
                while (entries.size() < limit && (entries.isEmpty() || bytes < maxReplyBytes) && it.hasNext()) {
                    KvEntry entry = it.next();
                    entries.add(entry);
                    bytes += entry.key().length + entry.value().length;
                }
            }
        }
        out.arrayHeader(entries.size() * 2);
        for (KvEntry entry : entries) {
            out.bulk(entry.key());
            out.bulk(entry.value());
        }
        return Outcome.READ;
    }

    private Outcome ping(byte[][] args, RespWriter out) throws CommandError {
        arity(args, 1, 2);
        if (args.length == 1) {
            out.simpleString("PONG");
        } else {
            out.bulk(args[1]);
        }
        return Outcome.READ;
    }

    private Outcome echo(byte[][] args, RespWriter out) throws CommandError {
        arity(args, 2, 2);
        out.bulk(args[1]);
        return Outcome.READ;
    }

    private Outcome config(byte[][] args, RespWriter out) throws CommandError {
        arity(args, 2, Integer.MAX_VALUE);
        String sub = upper(args[1]);
        if (!sub.equals("GET")) {
            throw new CommandError("ERR unknown subcommand '" + printable(args[1]) + "'");
        }
        if (args.length < 3) {
            throw new CommandError("ERR wrong number of arguments for 'config|get' command");
        }
        List<String> pairs = new ArrayList<>();
        for (int i = 2; i < args.length; i++) {
            switch (lower(args[i])) {
                case "save" -> pairs.addAll(List.of("save", ""));
                case "appendonly" -> pairs.addAll(List.of("appendonly", "yes"));
                default -> { }
            }
        }
        out.arrayHeader(pairs.size());
        for (String s : pairs) {
            out.bulk(s.getBytes(StandardCharsets.US_ASCII));
        }
        return Outcome.READ;
    }

    private Outcome client(byte[][] args, RespWriter out) throws CommandError {
        arity(args, 2, Integer.MAX_VALUE);
        switch (upper(args[1])) {
            case "SETNAME", "SETINFO" -> out.simpleString("OK");
            case "GETNAME" -> out.nullBulk();
            default -> throw new CommandError("ERR unknown subcommand '" + printable(args[1]) + "'");
        }
        return Outcome.READ;
    }

    private Outcome info(byte[][] args, RespWriter out) {
        Set<String> sections = new HashSet<>();
        for (int i = 1; i < args.length; i++) {
            sections.add(lower(args[i]));
        }
        boolean all = sections.isEmpty() || sections.contains("all") || sections.contains("default")
                || sections.contains("everything");
        StringBuilder sb = new StringBuilder();
        if (all || sections.contains("server")) {
            serverSection(sb);
        }
        if (all || sections.contains("stats")) {
            statsSection(sb);
        }
        if (all || sections.contains("storage")) {
            storageSection(sb);
        }
        if (cluster != null && (all || sections.contains("cluster"))) {
            section(sb, "Cluster");
            cluster.info((name, value) -> field(sb, name, value));
        }
        out.bulk(sb.toString().getBytes(StandardCharsets.UTF_8));
        return Outcome.READ;
    }

    private void serverSection(StringBuilder sb) {
        section(sb, "Server");
        field(sb, "lsmkv_version", VERSION);
        field(sb, "role", cluster == null ? "master" : cluster.role());
        field(sb, "process_id", ProcessHandle.current().pid());
        field(sb, "tcp_port", port);
        field(sb, "fsync", fsync);
        field(sb, "uptime_in_seconds", serverStats.uptimeSeconds());
        field(sb, "java_version", Runtime.version());
    }

    private void statsSection(StringBuilder sb) {
        Stats s = store.stats();
        section(sb, "Stats");
        field(sb, "connected_clients", serverStats.connectedClients());
        field(sb, "total_connections_received", serverStats.connectionsReceived());
        field(sb, "total_commands_processed", serverStats.commandsProcessed());
        field(sb, "protocol_errors", serverStats.protocolErrors());
        field(sb, "clients_closed_for_output", serverStats.clientsClosedForOutput());
        field(sb, "group_commit_syncs", serverStats.walSyncRounds());
        field(sb, "puts", s.puts());
        field(sb, "deletes", s.deletes());
        field(sb, "write_batches", s.writeBatches());
        field(sb, "gets", s.gets());
        field(sb, "get_misses", s.getMisses());
        field(sb, "scans", s.scans());
        field(sb, "wal_syncs", s.walSyncs());
        field(sb, "flushes", s.flushes());
        field(sb, "compactions", s.compactions());
        field(sb, "trivial_moves", s.trivialMoves());
        field(sb, "slowdown_stalls", s.slowdownStalls());
        field(sb, "memtable_stalls", s.memtableStalls());
        field(sb, "level0_stalls", s.level0Stalls());
        field(sb, "stall_ms", s.stallNanos() / 1_000_000);
    }

    private void storageSection(StringBuilder sb) {
        Stats s = store.stats();
        section(sb, "Storage");
        if (store instanceof LsmStore lsm) {
            int files = 0;
            long bytes = 0;
            for (LsmStore.LevelSummary level : lsm.levels()) {
                files += level.files();
                bytes += level.bytes();
                field(sb, "level" + level.level(), "files=" + level.files() + ",bytes=" + level.bytes());
            }
            field(sb, "total_files", files);
            field(sb, "total_table_bytes", bytes);
        }
        field(sb, "user_bytes_written", s.userBytes());
        field(sb, "write_amplification", String.format(Locale.ROOT, "%.2f", s.writeAmplification()));
        field(sb, "bloom_checks", s.bloomChecks());
        field(sb, "bloom_negative_rate", ratio(s.bloomNegatives(), s.bloomChecks()));
        field(sb, "bloom_false_positive_rate", ratio(s.bloomFalsePositives(), s.bloomChecks() - s.bloomNegatives()));
        field(sb, "block_reads", s.blockReads());
        field(sb, "cache_hits", s.cacheHits());
        field(sb, "cache_misses", s.cacheMisses());
        field(sb, "cache_hit_rate", ratio(s.cacheHits(), s.cacheHits() + s.cacheMisses()));
        String error = s.backgroundError();
        field(sb, "background_error", error == null ? "none" : error.replace('\r', ' ').replace('\n', ' '));
    }

    private static void section(StringBuilder sb, String name) {
        if (!sb.isEmpty()) {
            sb.append("\r\n");
        }
        sb.append("# ").append(name).append("\r\n");
    }

    private static void field(StringBuilder sb, String name, Object value) {
        sb.append(name).append(':').append(value).append("\r\n");
    }

    private static String ratio(long part, long whole) {
        return whole <= 0 ? "0.0000" : String.format(Locale.ROOT, "%.4f", (double) part / whole);
    }

    private void checkKey(byte[] key) throws CommandError {
        if (cluster != null && key.length > 0 && key[0] == 0) {
            throw new CommandError(RESERVED);
        }
    }

    private void checkKeys(byte[][] args) throws CommandError {
        for (int i = 1; i < args.length; i++) {
            checkKey(args[i]);
        }
    }

    private static void arity(byte[][] args, int min, int max) throws CommandError {
        if (args.length < min || args.length > max) {
            throw wrongArity(args);
        }
    }

    private static CommandError wrongArity(byte[][] args) {
        return new CommandError("ERR wrong number of arguments for '" + lower(args[0]) + "' command");
    }

    private static CommandError syntaxError() {
        return new CommandError("ERR syntax error");
    }

    /** Parses a decimal integer the way Redis does: optional minus sign, digits, nothing else. */
    static long parseLong(byte[] text) throws CommandError {
        CommandError notInteger = new CommandError("ERR value is not an integer or out of range");
        if (text.length == 0 || text.length > 20) {
            throw notInteger;
        }
        boolean negative = text[0] == '-';
        int i = negative ? 1 : 0;
        if (i == text.length) {
            throw notInteger;
        }
        long n = 0;
        for (; i < text.length; i++) {
            int digit = text[i] - '0';
            if (digit < 0 || digit > 9 || n > (Long.MAX_VALUE - digit) / 10) {
                throw notInteger;
            }
            n = n * 10 + digit;
        }
        return negative ? -n : n;
    }

    private static boolean isSingle(byte[] arg, char c) {
        return arg.length == 1 && arg[0] == c;
    }

    /** The upper-cased command name; names longer than any command become "" (unknown). */
    private static String commandName(byte[] arg) {
        return arg.length > 16 ? "" : upper(arg);
    }

    private static String upper(byte[] arg) {
        return new String(arg, StandardCharsets.ISO_8859_1).toUpperCase(Locale.ROOT);
    }

    private static String lower(byte[] arg) {
        return new String(arg, StandardCharsets.ISO_8859_1).toLowerCase(Locale.ROOT);
    }

    /** The argument as text for an error message, cut short; {@link RespWriter#error} strips CR/LF. */
    private static String printable(byte[] arg) {
        int n = Math.min(arg.length, MAX_NAME_IN_ERROR);
        String s = new String(arg, 0, n, StandardCharsets.ISO_8859_1);
        return n < arg.length ? s + "..." : s;
    }
}
