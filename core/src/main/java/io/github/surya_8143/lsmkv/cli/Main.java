package io.github.surya_8143.lsmkv.cli;

import io.github.surya_8143.lsmkv.SpaceUsage;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.cluster.ClusterConfig;
import io.github.surya_8143.lsmkv.cluster.ClusterNode;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.raft.RaftServer;
import io.github.surya_8143.lsmkv.server.EventLoopServer;
import io.github.surya_8143.lsmkv.server.ServerConfig;
import io.github.surya_8143.lsmkv.sstable.Footer;
import io.github.surya_8143.lsmkv.sstable.IndexBlock;
import io.github.surya_8143.lsmkv.sstable.TableIterator;
import io.github.surya_8143.lsmkv.sstable.TableReader;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.Manifest;
import io.github.surya_8143.lsmkv.version.ManifestState;
import io.github.surya_8143.lsmkv.version.TableCache;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import io.github.surya_8143.lsmkv.version.VersionEdit.LeveledFile;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Command-line entry point ({@code java -jar lsm-kv-core.jar <command> ...}).
 *
 * <pre>
 *   dump-sst &lt;file&gt;        footer, index, every entry and summary stats of one table
 *   dump-manifest &lt;dir&gt;    the store's live tables per level, from its MANIFEST
 *   stats &lt;dir&gt;            files, bytes and key range per level, logs, and space amplification
 *   server [flags]         serve a store over the Redis protocol until Ctrl+C:
 *                          --dir data --port 6380 --bind 127.0.0.1 --fsync always|everysec|no --cache-mb 64
 *   node --id N --peers L  run node N of a replicated cluster until Ctrl+C; L lists every node as
 *                          id=host:raftPort/clientPort, comma-separated; also --dir (data/nN),
 *                          --bind (the node's host from L), --cache-mb and --tick-ms (10)
 * </pre>
 *
 * Every command but {@code server} and {@code node} only reads: {@code stats} opens the tables the MANIFEST lists
 * without opening the store, so it replays no log, writes no MANIFEST, takes no lock and starts no
 * compaction.
 *
 * Keys and values print as quoted text when they are printable ASCII and as hex otherwise; long
 * values are cut at 32 bytes. Exit codes: 0 success, 1 error, 2 bad usage.
 */
public final class Main {

    private static final int SHOWN_VALUE_BYTES = 32;

    private Main() {}

    /** Runs a command and exits with its status. */
    public static void main(String[] args) {
        int status = run(args, System.out, System.err);
        if (status != 0) {
            System.exit(status);
        }
    }

    /** Runs a command, printing to {@code out} and {@code err}, and returns the exit status. */
    public static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length >= 1 && args[0].equals("server")) {
            return serve(Arrays.copyOfRange(args, 1, args.length), out, err);
        }
        if (args.length >= 1 && args[0].equals("node")) {
            return node(Arrays.copyOfRange(args, 1, args.length), out, err);
        }
        if (args.length != 2) {
            return usage(err);
        }
        try {
            switch (args[0]) {
                case "dump-sst" -> dumpTable(Path.of(args[1]), out);
                case "dump-manifest" -> dumpManifest(Path.of(args[1]), out);
                case "stats" -> printStats(Path.of(args[1]), out);
                default -> {
                    return usage(err);
                }
            }
            return 0;
        } catch (IOException | RuntimeException e) {
            err.println("error: " + e);
            return 1;
        }
    }

    private static int usage(PrintStream err) {
        err.println("usage: lsm-kv dump-sst <file> | dump-manifest <dir> | stats <dir>");
        err.println("       lsm-kv server [--dir data] [--port 6380] [--bind 127.0.0.1] "
                + "[--fsync always|everysec|no] [--cache-mb 64]");
        err.println("       lsm-kv node --id 1 --peers 1=127.0.0.1:7001/6381,2=127.0.0.1:7002/6382,3=127.0.0.1:7003/6383 "
                + "[--dir data/n1] [--bind host] [--cache-mb 64] [--tick-ms 10]");
        return 2;
    }

    /**
     * Runs one node of a cluster until the process is told to stop or the node fails. Its ports come
     * from {@code --peers}, and its durability from the Raft log, so {@code --port} and {@code --fsync}
     * don't apply.
     */
    private static int node(String[] flags, PrintStream out, PrintStream err) {
        ClusterConfig cluster;
        ServerConfig config;
        Duration tick;
        try {
            Integer id = null;
            String peers = null;
            int tickMillis = (int) RaftServer.DEFAULT_TICK.toMillis();
            boolean dirGiven = false;
            boolean bindGiven = false;
            List<String> serverFlags = new ArrayList<>();
            for (int i = 0; i < flags.length; i += 2) {
                if (i + 1 >= flags.length) {
                    throw new IllegalArgumentException("missing a value after " + flags[i]);
                }
                switch (flags[i]) {
                    case "--id" -> id = parseId(flags[i + 1]);
                    case "--tick-ms" -> tickMillis = parseTick(flags[i + 1]);
                    case "--peers" -> peers = flags[i + 1];
                    case "--port", "--fsync" -> throw new IllegalArgumentException(flags[i]
                            + " doesn't apply to a cluster node: its ports come from --peers, its durability from the Raft log");
                    default -> {
                        dirGiven |= flags[i].equals("--dir");
                        bindGiven |= flags[i].equals("--bind");
                        serverFlags.add(flags[i]);
                        serverFlags.add(flags[i + 1]);
                    }
                }
            }
            if (id == null || peers == null) {
                throw new IllegalArgumentException("node needs --id and --peers");
            }
            cluster = ClusterConfig.parse(id, peers);
            config = ServerConfig.parse(serverFlags.toArray(String[]::new));
            if (!dirGiven) {
                config = config.withDir(Path.of("data", "n" + id));
            }
            if (!bindGiven) {
                config = config.withBind(cluster.self().host());
            }
            tick = Duration.ofMillis(tickMillis);
        } catch (IllegalArgumentException e) {
            err.println("error: " + e.getMessage());
            return usage(err);
        }
        ClusterNode node;
        try {
            node = ClusterNode.start(cluster, config, tick);
        } catch (IOException | RuntimeException e) {
            err.println("error: " + e);
            return 1;
        }
        Thread hook = new Thread(() -> closeQuietly(node, err), "lsmkv-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        out.printf("lsm-kv node %d serving %s on %s:%d (raft %s:%d, %d nodes); Ctrl+C to stop%n", cluster.id(),
                config.dir().toAbsolutePath(), config.bind(), node.clientPort(), config.bind(),
                node.raftAddress().getPort(), cluster.members().size());
        out.flush();
        try {
            node.awaitTermination();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        Throwable failure = node.failure();
        closeQuietly(node, err);
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException shuttingDown) {
            // The hook is closing the node.
        }
        if (failure != null) {
            err.println("error: node stopped: " + failure);
            return 1;
        }
        return 0;
    }

    private static int parseTick(String text) {
        try {
            int millis = Integer.parseInt(text);
            if (millis >= 1 && millis <= 10_000) {
                return millis;
            }
        } catch (NumberFormatException e) {
            // Reported below.
        }
        throw new IllegalArgumentException("--tick-ms needs a number of milliseconds from 1 to 10000, not " + text);
    }

    private static int parseId(String text) {
        try {
            return Integer.parseInt(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--id needs a number, not " + text, e);
        }
    }

    private static void closeQuietly(ClusterNode node, PrintStream err) {
        try {
            node.close();
        } catch (IOException | RuntimeException e) {
            err.println("error: closing the node: " + e);
        }
    }

    /**
     * Serves a store until the process is told to stop (Ctrl+C, SIGTERM) or the server fails. A
     * shutdown hook stops the server, which closes the store, so acknowledged writes are made durable
     * before the process exits.
     */
    private static int serve(String[] flags, PrintStream out, PrintStream err) {
        ServerConfig config;
        try {
            config = ServerConfig.parse(flags);
        } catch (IllegalArgumentException e) {
            err.println("error: " + e.getMessage());
            return usage(err);
        }
        EventLoopServer server;
        try {
            server = EventLoopServer.start(config);
        } catch (IOException | RuntimeException e) {
            err.println("error: " + e);
            return 1;
        }
        Thread hook = new Thread(server::stop, "lsmkv-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        out.printf("lsm-kv serving %s on %s:%d (fsync %s); Ctrl+C to stop%n",
                config.dir().toAbsolutePath(), config.bind(), server.port(), config.fsync());
        out.flush();
        try {
            server.awaitTermination();
        } catch (InterruptedException e) {
            server.stop();
            Thread.currentThread().interrupt();
        }
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException shuttingDown) {
            // The hook is what stopped the server.
        }
        if (server.failure() != null) {
            err.println("error: server stopped: " + server.failure());
            return 1;
        }
        return 0;
    }

    private static void dumpTable(Path file, PrintStream out) throws IOException {
        long number = FileNames.parse(file.getFileName().toString())
                .map(FileNames.ParsedName::number).orElse(0L);
        try (TableReader table = TableReader.open(NioEnv.INSTANCE, file, number)) {
            Footer footer = table.footer();
            out.printf("Table %s (%,d bytes)%n", file.getFileName(), NioEnv.INSTANCE.size(file));
            out.printf("Footer: bloom @%d len %d, index @%d len %d, entries %d, version %d%n",
                    footer.bloomOffset(), footer.bloomLength(), footer.indexOffset(), footer.indexLength(),
                    footer.entries(), footer.version());
            if (table.hasFilter()) {
                out.printf("Bloom: %,d bits, k = %d, %.1f bits per key%n", table.filter().numBits(),
                        table.filter().hashCount(), (double) table.filter().numBits() / Math.max(1, footer.entries()));
            } else {
                out.println("Bloom: none");
            }

            IndexBlock index = table.index();
            out.printf("Index: %d data blocks%n", index.count());
            for (int i = 0; i < index.count(); i++) {
                out.printf("  block %d: offset %d, size %d, last key %s%n",
                        i, index.offset(i), index.size(i), Bytes.describe(index.lastKey(i)));
            }

            out.println("Entries:");
            long entries = 0;
            long tombstones = 0;
            long keyBytes = 0;
            long valueBytes = 0;
            try (TableIterator it = table.iterator()) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    Value value = it.value();
                    out.printf("  %s = %s%n", Bytes.describe(it.key()), describe(value));
                    entries++;
                    tombstones += value.tombstone() ? 1 : 0;
                    keyBytes += it.key().length;
                    valueBytes += value.bytes().length;
                }
            }
            out.printf("Stats: %d entries (%d tombstone%s), %d data blocks, %,d key bytes, %,d value bytes%n",
                    entries, tombstones, tombstones == 1 ? "" : "s", index.count(), keyBytes, valueBytes);
        }
    }

    private static void dumpManifest(Path dir, PrintStream out) throws IOException {
        ManifestState state = Manifest.read(NioEnv.INSTANCE, dir)
                .orElseThrow(() -> new IOException("no MANIFEST in " + dir));
        out.printf("MANIFEST in %s%n", dir);
        out.printf("format %d, next file %d, log number %d, levels %d%n",
                Manifest.FORMAT_VERSION, state.nextFileNumber(), state.logNumber(), state.levels());
        byte[][] pointers = state.compactPointers();
        for (int level = 0; level < pointers.length; level++) {
            if (pointers[level] != null) {
                out.printf("compact pointer L%d = %s%n", level, Bytes.describe(pointers[level]));
            }
        }
        for (int level = 0; level < state.levels(); level++) {
            List<FileMeta> files = new ArrayList<>();
            for (LeveledFile f : state.files()) {
                if (f.level() == level) {
                    files.add(f.file());
                }
            }
            if (files.isEmpty()) {
                continue;
            }
            long bytes = files.stream().mapToLong(FileMeta::size).sum();
            out.printf("L%d: %d file%s, %,d bytes%n", level, files.size(), files.size() == 1 ? "" : "s", bytes);
            for (FileMeta f : files) {
                out.printf("  #%d [%s .. %s] %d entries, %,d bytes%n",
                        f.number(), Bytes.describe(f.smallest()), Bytes.describe(f.largest()), f.entries(), f.size());
            }
        }
    }

    private static void printStats(Path dir, PrintStream out) throws IOException {
        ManifestState state = Manifest.read(NioEnv.INSTANCE, dir)
                .orElseThrow(() -> new IOException("no MANIFEST in " + dir));
        VersionEdit edit = new VersionEdit();
        state.files().forEach(f -> edit.addFile(f.level(), f.file()));
        Version empty = Version.empty(state.levels());
        Version version;
        try {
            version = empty.apply(edit, new TableCache(NioEnv.INSTANCE, dir, new Stats(), null));
        } finally {
            empty.unref();
        }
        try {
            out.printf("Store in %s%n", dir);
            out.printf("MANIFEST: next file %d, log number %d, %d levels%n",
                    state.nextFileNumber(), state.logNumber(), state.levels());
            for (int level = 0; level < version.numLevels(); level++) {
                List<FileMeta> files = version.files(level);
                if (files.isEmpty()) {
                    continue;
                }
                byte[] smallest = files.getFirst().smallest();
                byte[] largest = files.getFirst().largest();
                for (FileMeta f : files) {
                    smallest = Bytes.compare(f.smallest(), smallest) < 0 ? f.smallest() : smallest;
                    largest = Bytes.compare(f.largest(), largest) > 0 ? f.largest() : largest;
                }
                out.printf("L%d: %d file%s, %,d bytes, keys [%s .. %s]%n", level, files.size(),
                        files.size() == 1 ? "" : "s", version.levelBytes(level), Bytes.describe(smallest),
                        Bytes.describe(largest));
            }
            int tables = version.totalFiles();
            SpaceUsage usage = SpaceUsage.measure(version);
            out.printf("Tables: %d file%s, %,d bytes%n", tables, tables == 1 ? "" : "s", usage.tableBytes());

            int logs = 0;
            long logBytes = 0;
            for (Path p : NioEnv.INSTANCE.list(dir)) {
                var parsed = FileNames.parse(p.getFileName().toString());
                if (parsed.isPresent() && parsed.get().type() == FileNames.FileType.LOG) {
                    logs++;
                    logBytes += NioEnv.INSTANCE.size(p);
                }
            }
            out.printf("Logs: %d file%s, %,d bytes (writes not yet in a table; not counted below)%n",
                    logs, logs == 1 ? "" : "s", logBytes);
            out.printf("Live data (merge of every table): %,d keys, %,d bytes%n", usage.liveKeys(), usage.liveBytes());
            out.printf(Locale.ROOT, "Space amplification: %.2f (table bytes / live bytes)%n", usage.amplification());
        } finally {
            version.unref();
        }
    }

    private static String describe(Value value) {
        if (value.tombstone()) {
            return "TOMBSTONE";
        }
        byte[] bytes = value.bytes();
        if (bytes.length <= SHOWN_VALUE_BYTES) {
            return Bytes.describe(bytes);
        }
        return Bytes.describe(Arrays.copyOf(bytes, SHOWN_VALUE_BYTES)) + "... (" + bytes.length + " bytes)";
    }
}
