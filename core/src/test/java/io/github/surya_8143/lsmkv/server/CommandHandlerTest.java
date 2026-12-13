package io.github.surya_8143.lsmkv.server;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.server.CommandHandler.Outcome;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CommandHandlerTest {

    @TempDir
    Path dir;

    private LsmStore store;
    private ServerStats serverStats;
    private CommandHandler handler;
    private final RespWriter out = new RespWriter();
    private Outcome lastOutcome;

    @BeforeEach
    void open() throws IOException {
        store = LsmStore.open(dir, Options.defaults());
        serverStats = new ServerStats();
        handler = new CommandHandler(store, serverStats, ServerConfig.Fsync.EVERYSEC, 6380, 1 << 20);
    }

    @AfterEach
    void close() throws IOException {
        store.close();
    }

    /** Runs a command given as ISO-8859-1 strings and returns the reply's bytes as a string. */
    private String run(String... args) {
        byte[][] command = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            command[i] = args[i].getBytes(ISO_8859_1);
        }
        return run(command);
    }

    private String run(byte[][] command) {
        lastOutcome = handler.execute(command, out);
        ByteBuffer reply = out.outgoing();
        byte[] bytes = new byte[reply.remaining()];
        reply.get(bytes);
        out.consumed(bytes.length);
        return new String(bytes, ISO_8859_1);
    }

    private static String bulk(String s) {
        return "$" + s.length() + "\r\n" + s + "\r\n";
    }

    @Test
    void pingAndEcho() {
        assertEquals("+PONG\r\n", run("PING"));
        assertEquals(bulk("hello"), run("PING", "hello"));
        assertEquals("-ERR wrong number of arguments for 'ping' command\r\n", run("PING", "a", "b"));
        assertEquals(bulk("a b"), run("ECHO", "a b"));
        assertEquals("-ERR wrong number of arguments for 'echo' command\r\n", run("ECHO"));
        assertEquals(Outcome.READ, lastOutcome);
    }

    @Test
    void commandNamesAreCaseInsensitive() {
        assertEquals("+OK\r\n", run("set", "k", "v"));
        assertEquals(bulk("v"), run("GeT", "k"));
        assertEquals("+PONG\r\n", run("ping"));
    }

    @Test
    void setAndGet() throws IOException {
        assertEquals("$-1\r\n", run("GET", "k"));
        assertEquals(Outcome.READ, lastOutcome);
        assertEquals("+OK\r\n", run("SET", "k", "v1"));
        assertEquals(Outcome.WROTE, lastOutcome);
        assertEquals(bulk("v1"), run("GET", "k"));
        assertEquals("+OK\r\n", run("SET", "k", ""));
        assertEquals("$0\r\n\r\n", run("GET", "k"));
        assertArrayEquals(new byte[0], store.get("k".getBytes(ISO_8859_1)));
        assertEquals("-ERR wrong number of arguments for 'get' command\r\n", run("GET", "a", "b"));
        assertEquals("-ERR wrong number of arguments for 'set' command\r\n", run("SET", "k"));
    }

    @Test
    void setNxAndXxApplyOnlyWhenTheirConditionHolds() {
        assertEquals("$-1\r\n", run("SET", "k", "v0", "XX"));
        assertEquals(Outcome.READ, lastOutcome);
        assertEquals("$-1\r\n", run("GET", "k"));

        assertEquals("+OK\r\n", run("SET", "k", "v1", "nx"));
        assertEquals(Outcome.WROTE, lastOutcome);
        assertEquals("$-1\r\n", run("SET", "k", "v2", "NX"));
        assertEquals(Outcome.READ, lastOutcome);
        assertEquals(bulk("v1"), run("GET", "k"));

        assertEquals("+OK\r\n", run("SET", "k", "v3", "XX"));
        assertEquals(bulk("v3"), run("GET", "k"));
    }

    @Test
    void setRejectsTtlsAndUnknownOptions() {
        assertEquals("-ERR TTL not supported\r\n", run("SET", "k", "v", "EX", "10"));
        assertEquals("-ERR TTL not supported\r\n", run("SET", "k", "v", "px", "10"));
        assertEquals("-ERR TTL not supported\r\n", run("SET", "k", "v", "KEEPTTL"));
        assertEquals("-ERR syntax error\r\n", run("SET", "k", "v", "NX", "XX"));
        assertEquals("-ERR syntax error\r\n", run("SET", "k", "v", "FOO"));
        assertEquals("$-1\r\n", run("GET", "k"), "a refused SET writes nothing");
    }

    @Test
    void delCountsDistinctExistingKeysAndDeletesThemTogether() {
        run("MSET", "a", "1", "b", "2", "c", "3");
        long batchesBefore = store.stats().writeBatches();
        assertEquals(":2\r\n", run("DEL", "a", "b", "a", "missing"));
        assertEquals(Outcome.WROTE, lastOutcome);
        assertEquals(batchesBefore + 1, store.stats().writeBatches(), "one atomic batch");
        assertEquals("$-1\r\n", run("GET", "a"));
        assertEquals("$-1\r\n", run("GET", "b"));
        assertEquals(bulk("3"), run("GET", "c"));

        assertEquals(":0\r\n", run("DEL", "a", "missing"));
        assertEquals(Outcome.READ, lastOutcome, "deleting nothing writes nothing");
        assertEquals(batchesBefore + 1, store.stats().writeBatches());
    }

    @Test
    void existsCountsRepeatedKeysEachTime() {
        run("SET", "a", "1");
        assertEquals(":2\r\n", run("EXISTS", "a", "a", "missing"));
        assertEquals(":0\r\n", run("EXISTS", "missing"));
        assertEquals("-ERR wrong number of arguments for 'exists' command\r\n", run("EXISTS"));
    }

    @Test
    void mgetAndMset() {
        assertEquals("+OK\r\n", run("MSET", "a", "1", "b", "2"));
        assertEquals(Outcome.WROTE, lastOutcome);
        assertEquals("*3\r\n" + bulk("1") + "$-1\r\n" + bulk("2"), run("MGET", "a", "missing", "b"));
        assertEquals("-ERR wrong number of arguments for 'mset' command\r\n", run("MSET", "a", "1", "b"));
        assertEquals("-ERR wrong number of arguments for 'mset' command\r\n", run("MSET"));
        assertEquals("-ERR wrong number of arguments for 'mget' command\r\n", run("MGET"));
    }

    @Test
    void rangeReturnsKeyValuePairsInOrderWithinBounds() {
        run("MSET", "c", "3", "a", "1", "e", "5", "b", "2", "d", "4");
        assertEquals("*4\r\n" + bulk("b") + bulk("2") + bulk("c") + bulk("3"), run("RANGE", "b", "d"));
        assertEquals("*10\r\n" + bulk("a") + bulk("1") + bulk("b") + bulk("2") + bulk("c") + bulk("3")
                + bulk("d") + bulk("4") + bulk("e") + bulk("5"), run("RANGE", "-", "+"));
        assertEquals("*4\r\n" + bulk("d") + bulk("4") + bulk("e") + bulk("5"), run("RANGE", "d", "+"));
        assertEquals("*4\r\n" + bulk("a") + bulk("1") + bulk("b") + bulk("2"), run("RANGE", "-", "+", "limit", "2"));
        assertEquals("*0\r\n", run("RANGE", "-", "+", "LIMIT", "0"));
        assertEquals("*0\r\n", run("RANGE", "d", "b"));
        assertEquals(Outcome.READ, lastOutcome);
    }

    @Test
    void rangeLimitsDefaultAndCap() {
        for (int i = 0; i < CommandHandler.DEFAULT_RANGE_LIMIT + 5; i++) {
            run("SET", "k%05d".formatted(i), "v");
        }
        assertTrue(run("RANGE", "-", "+").startsWith("*" + 2 * CommandHandler.DEFAULT_RANGE_LIMIT + "\r\n"));
        assertTrue(run("RANGE", "-", "+", "LIMIT", "100000").startsWith("*" + 2 * (CommandHandler.DEFAULT_RANGE_LIMIT + 5) + "\r\n"));
        assertEquals("-ERR LIMIT must be between 0 and 100000\r\n", run("RANGE", "-", "+", "LIMIT", "100001"));
        assertEquals("-ERR LIMIT must be between 0 and 100000\r\n", run("RANGE", "-", "+", "LIMIT", "-1"));
        assertEquals("-ERR value is not an integer or out of range\r\n", run("RANGE", "-", "+", "LIMIT", "ten"));
        assertEquals("-ERR syntax error\r\n", run("RANGE", "-", "+", "COUNT", "1"));
        assertEquals("-ERR wrong number of arguments for 'range' command\r\n", run("RANGE", "a"));
        assertEquals("-ERR wrong number of arguments for 'range' command\r\n", run("RANGE", "a", "b", "LIMIT"));
    }

    @Test
    void oneCommandsReplyIsBoundedByTheReplyLimit() {
        handler = new CommandHandler(store, serverStats, ServerConfig.Fsync.EVERYSEC, 6380, 1_000);
        String value = "v".repeat(300);
        for (int i = 0; i < 10; i++) {
            run("SET", "k" + i, value);
        }
        // Each pair is 302 bytes: RANGE stops at the first pair that reaches 1,000 bytes.
        String page = run("RANGE", "-", "+");
        assertTrue(page.startsWith("*8\r\n$2\r\nk0\r\n"), page.substring(0, 20));
        assertTrue(page.contains("$2\r\nk3\r\n") && !page.contains("$2\r\nk4\r\n"));
        assertTrue(run("RANGE", "k4", "+").startsWith("*8\r\n$2\r\nk4\r\n"), "the client pages on");

        assertEquals("*3\r\n" + bulk(value) + bulk(value) + bulk(value), run("MGET", "k0", "k1", "k2"));
        assertEquals("-ERR MGET reply would exceed 1000 bytes; ask for fewer keys\r\n", run("MGET", "k0", "k1", "k2", "k3"));

        run("SET", "huge", "h".repeat(5_000));
        assertEquals("*2\r\n" + bulk("huge") + bulk("h".repeat(5_000)), run("RANGE", "huge", "+", "LIMIT", "5"),
                "a pair bigger than the limit still comes back alone, so paging always progresses");
    }

    @Test
    void unexpectedStoreExceptionsReplyWithAnErrorInsteadOfEscaping() {
        KvIterator failing = new KvIterator() {
            @Override
            public boolean hasNext() {
                throw new UncheckedIOException(new IOException("disk on fire"));
            }

            @Override
            public KvEntry next() {
                throw new AssertionError();
            }

            @Override
            public void close() {}
        };
        KvStore broken = (KvStore) Proxy.newProxyInstance(KvStore.class.getClassLoader(), new Class<?>[] {KvStore.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "scan" -> failing;
                    case "stats" -> store.stats();
                    default -> throw new NullPointerException("boom");
                });
        handler = new CommandHandler(broken, serverStats, ServerConfig.Fsync.EVERYSEC, 6380, 1 << 20);
        assertEquals("-ERR internal error: java.lang.NullPointerException: boom\r\n", run("GET", "k"));
        assertEquals("-ERR storage error: disk on fire\r\n", run("RANGE", "-", "+"));
        assertEquals(Outcome.READ, lastOutcome);
        assertEquals("+PONG\r\n", run("PING"));
    }

    @Test
    void valuesAreBinarySafe() {
        byte[] key = {0, (byte) 0xFF, '\r', '\n'};
        byte[] value = new byte[256];
        for (int i = 0; i < value.length; i++) {
            value[i] = (byte) i;
        }
        assertEquals("+OK\r\n", run(new byte[][] {"SET".getBytes(ISO_8859_1), key, value}));
        String reply = run(new byte[][] {"GET".getBytes(ISO_8859_1), key});
        assertEquals("$256\r\n" + new String(value, ISO_8859_1) + "\r\n", reply);
    }

    @Test
    void invalidKeysReplyWithAnErrorAndNoPartialReply() {
        assertTrue(run("SET", "", "v").startsWith("-ERR "));
        assertEquals(Outcome.READ, lastOutcome);
        run("SET", "a", "1");
        String reply = run("MGET", "a", "");
        assertTrue(reply.startsWith("-ERR ") && reply.indexOf('*') < 0, reply);
        assertTrue(run("MSET", "b", "2", "", "3").startsWith("-ERR "));
        assertEquals("$-1\r\n", run("GET", "b"), "an invalid MSET applies none of its pairs");
    }

    @Test
    void aClosedStoreRepliesWithAnError() throws IOException {
        store.close();
        assertTrue(run("GET", "k").startsWith("-ERR "));
        assertTrue(run("SET", "k", "v").startsWith("-ERR "));
        assertEquals(Outcome.READ, lastOutcome);
    }

    @Test
    void infoReportsServerStatsAndStorage() {
        run("SET", "k", "v");
        String all = run("INFO");
        for (String expected : new String[] {"# Server\r\n", "tcp_port:6380\r\n", "fsync:everysec\r\n", "role:master\r\n",
                "# Stats\r\n", "puts:1\r\n", "\r\n# Storage\r\n", "level0:files=0,bytes=0\r\n", "total_files:0\r\n",
                "cache_hit_rate:"}) {
            assertTrue(all.contains(expected), () -> "missing " + expected.strip() + " in\n" + all);
        }
        String storage = run("INFO", "Storage");
        assertTrue(storage.contains("# Storage") && !storage.contains("# Server") && !storage.contains("# Stats"), storage);
        assertEquals("$0\r\n\r\n", run("INFO", "nosuchsection"));
        assertTrue(run("INFO", "server", "stats").contains("total_commands_processed:"));
    }

    @Test
    void commandConfigAndClientKeepRedisToolsHappy() {
        assertEquals("*0\r\n", run("COMMAND"));
        assertEquals("*0\r\n", run("COMMAND", "DOCS"));
        assertEquals("*2\r\n" + bulk("save") + bulk(""), run("CONFIG", "GET", "save"));
        assertEquals("*4\r\n" + bulk("save") + bulk("") + bulk("appendonly") + bulk("yes"),
                run("config", "get", "SAVE", "appendonly"));
        assertEquals("*0\r\n", run("CONFIG", "GET", "maxmemory"));
        assertEquals("-ERR unknown subcommand 'SET'\r\n", run("CONFIG", "SET", "save", ""));
        assertEquals("-ERR wrong number of arguments for 'config|get' command\r\n", run("CONFIG", "GET"));
        assertEquals("-ERR wrong number of arguments for 'config' command\r\n", run("CONFIG"));
        assertEquals("+OK\r\n", run("CLIENT", "SETINFO", "lib-name", "jedis"));
        assertEquals("+OK\r\n", run("CLIENT", "SETNAME", "me"));
        assertEquals("$-1\r\n", run("CLIENT", "GETNAME"));
        assertEquals("-ERR unknown subcommand 'KILL'\r\n", run("CLIENT", "KILL", "x"));
    }

    @Test
    void quitRepliesOkAndAsksToClose() {
        assertEquals("+OK\r\n", run("QUIT"));
        assertEquals(Outcome.CLOSE, lastOutcome);
    }

    @Test
    void unknownCommandsNameThemselves() {
        assertEquals("-ERR unknown command 'flushall'\r\n", run("flushall"));
        String longName = "x".repeat(200);
        assertEquals("-ERR unknown command '" + "x".repeat(128) + "...'\r\n", run(longName));
        assertEquals("-ERR unknown command 'a  b'\r\n", run("a\r\nb"), "CR and LF each become a space");
        assertEquals(Outcome.READ, lastOutcome);
    }

    @Test
    void countsCommands() {
        run("PING");
        run("GET", "k");
        run("NOPE");
        assertEquals(3, serverStats.commandsProcessed());
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "7", "-7", "9223372036854775807", "-9223372036854775807"})
    void parsesIntegers(String text) throws Exception {
        assertEquals(Long.parseLong(text), CommandHandler.parseLong(text.getBytes(ISO_8859_1)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "-", "+1", "1a", " 1", "1.5", "9223372036854775808", "99999999999999999999"})
    void rejectsNonIntegers(String text) {
        Exception e = assertThrows(Exception.class, () -> CommandHandler.parseLong(text.getBytes(ISO_8859_1)));
        assertEquals("ERR value is not an integer or out of range", e.getMessage());
    }

    @Test
    void storeIsUntouchedByReadsAndErrors() throws IOException {
        run("GET", "k");
        run("EXISTS", "k");
        run("RANGE", "-", "+");
        run("SET", "k", "v", "EX", "1");
        assertEquals(0, store.stats().writeBatches());
        assertNull(store.get("k".getBytes(ISO_8859_1)));
        assertFalse(serverStats.commandsProcessed() == 0);
    }
}
