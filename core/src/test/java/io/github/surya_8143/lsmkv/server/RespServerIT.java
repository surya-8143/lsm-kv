package io.github.surya_8143.lsmkv.server;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.commands.ProtocolCommand;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.util.SafeEncoder;

/** The server, end to end, through a real Redis client library (Jedis) and raw sockets. */
class RespServerIT {

    private static final ProtocolCommand RANGE = () -> SafeEncoder.encode("RANGE");
    private static final ProtocolCommand COMMAND = () -> SafeEncoder.encode("COMMAND");
    private static final ProtocolCommand FOO = () -> SafeEncoder.encode("foo");

    @TempDir
    Path dir;

    private EventLoopServer server;

    @BeforeEach
    void start() throws IOException {
        server = EventLoopServer.start(ServerConfig.defaults(dir).withPort(0));
    }

    @AfterEach
    void stop() {
        server.stop();
        assertThat(server.failure()).isNull();
    }

    private Jedis jedis() {
        return new Jedis("127.0.0.1", server.port(), 10_000);
    }

    @Test
    void everyCommandWorksThroughJedis() {
        try (Jedis jedis = jedis()) {
            assertThat(jedis.ping()).isEqualTo("PONG");
            assertThat(jedis.ping("hi")).isEqualTo("hi");
            assertThat(jedis.echo("a b")).isEqualTo("a b");

            assertThat(jedis.get("k")).isNull();
            assertThat(jedis.set("k", "v1")).isEqualTo("OK");
            assertThat(jedis.get("k")).isEqualTo("v1");
            assertThat(jedis.set("k", "v2", SetParams.setParams().nx())).isNull();
            assertThat(jedis.set("k", "v3", SetParams.setParams().xx())).isEqualTo("OK");
            assertThat(jedis.set("other", "v", SetParams.setParams().xx())).isNull();
            assertThat(jedis.get("k")).isEqualTo("v3");
            assertThatThrownBy(() -> jedis.set("k", "v", SetParams.setParams().ex(10)))
                    .isInstanceOf(JedisDataException.class).hasMessage("ERR TTL not supported");

            assertThat(jedis.mset("a", "1", "b", "2", "c", "3")).isEqualTo("OK");
            assertThat(jedis.mget("a", "missing", "c")).containsExactly("1", null, "3");
            assertThat(jedis.exists("a", "a", "missing")).isEqualTo(2);
            assertThat(jedis.del("a", "missing", "a")).isEqualTo(1);
            assertThat(jedis.exists("a")).isFalse();

            @SuppressWarnings("unchecked")
            List<byte[]> range = (List<byte[]>) jedis.sendCommand(RANGE, "b", "+", "LIMIT", "2");
            assertThat(range).extracting(b -> new String(b, UTF_8)).containsExactly("b", "2", "c", "3");
            @SuppressWarnings("unchecked")
            List<byte[]> all = (List<byte[]>) jedis.sendCommand(RANGE, "-", "+");
            assertThat(all).extracting(b -> new String(b, UTF_8)).containsExactly("b", "2", "c", "3", "k", "v3");

            assertThat(jedis.info()).contains("# Server", "# Stats", "# Storage", "connected_clients:1");
            assertThat(jedis.info("storage")).contains("level0:").doesNotContain("# Server");
            assertThat(jedis.configGet("save")).isEqualTo(Map.of("save", ""));
            assertThat(jedis.configGet("appendonly")).isEqualTo(Map.of("appendonly", "yes"));
            assertThat((List<?>) jedis.sendCommand(COMMAND, "DOCS")).isEmpty();
            assertThatThrownBy(() -> jedis.sendCommand(FOO, "x"))
                    .isInstanceOf(JedisDataException.class).hasMessage("ERR unknown command 'foo'");
            assertThat(jedis.ping()).isEqualTo("PONG");
        }
    }

    @Test
    void everyByteValueRoundTrips() {
        try (Jedis jedis = jedis()) {
            for (int b = 0; b < 256; b++) {
                byte[] key = {'b', (byte) b};
                byte[] value = new byte[256];
                for (int i = 0; i < value.length; i++) {
                    value[i] = (byte) (b + i);
                }
                jedis.set(key, value);
            }
            for (int b = 0; b < 256; b++) {
                byte[] value = jedis.get(new byte[] {'b', (byte) b});
                assertThat(value).hasSize(256);
                assertThat(value[0]).isEqualTo((byte) b);
                assertThat(value[255]).isEqualTo((byte) (b + 255));
            }
        }
    }

    @Test
    void oneMebibyteValuesRoundTrip() {
        Random random = new Random(42);
        try (Jedis jedis = jedis()) {
            byte[][] values = new byte[4][1 << 20];
            for (int i = 0; i < values.length; i++) {
                random.nextBytes(values[i]);
                jedis.set(("big" + i).getBytes(UTF_8), values[i]);
            }
            for (int i = 0; i < values.length; i++) {
                assertThat(jedis.get(("big" + i).getBytes(UTF_8))).isEqualTo(values[i]);
            }
            List<byte[]> got = jedis.mget("big0".getBytes(UTF_8), "big3".getBytes(UTF_8));
            assertThat(got.get(0)).isEqualTo(values[0]);
            assertThat(got.get(1)).isEqualTo(values[3]);
        }
    }

    @Test
    void twoHundredClientsAtOnce() throws Exception {
        int clients = 200;
        int ops = 100;
        CountDownLatch allConnected = new CountDownLatch(clients);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> results = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                int client = c;
                results.add(pool.submit(() -> {
                    try (Jedis jedis = jedis()) {
                        jedis.ping();
                        allConnected.countDown();
                        allConnected.await();
                        for (int i = 0; i < ops; i++) {
                            String key = "c%03d-%03d".formatted(client, i);
                            jedis.set(key, key + "-value");
                            assertThat(jedis.get(key)).isEqualTo(key + "-value");
                            if (i % 10 == 9) {
                                assertThat(jedis.del(key)).isEqualTo(1);
                            }
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) {
                result.get(2, TimeUnit.MINUTES);
            }
        }
        assertThat(server.stats().connectionsReceived()).isGreaterThanOrEqualTo(clients);
        try (Jedis jedis = jedis()) {
            for (int c = 0; c < clients; c++) {
                assertThat(jedis.get("c%03d-%03d".formatted(c, 0))).isEqualTo("c%03d-000-value".formatted(c));
                assertThat(jedis.exists("c%03d-%03d".formatted(c, 9))).isFalse();
            }
            @SuppressWarnings("unchecked")
            List<byte[]> everything = (List<byte[]>) jedis.sendCommand(RANGE, "-", "+", "LIMIT", "100000");
            assertThat(everything).hasSize(2 * clients * ops * 9 / 10);
        }
    }

    @Test
    void inlineCommandsWorkAsInTelnet() throws IOException {
        try (RawClient raw = new RawClient(server.port())) {
            raw.send("SET greeting \"hello world\"\r\nGET greeting\r\nPING\n");
            assertThat(raw.readReply()).isEqualTo("OK");
            assertThat(new String((byte[]) raw.readReply(), ISO_8859_1)).isEqualTo("hello world");
            assertThat(raw.readReply()).isEqualTo("PONG");
        }
    }

    @Test
    void quitRepliesThenCloses() throws IOException {
        try (RawClient raw = new RawClient(server.port())) {
            raw.send(concat(RawClient.command("QUIT"), RawClient.command("PING")));
            assertThat(raw.readReply()).isEqualTo("OK");
            assertThat(raw.closedByServer()).as("commands after QUIT are dropped").isTrue();
        }
    }

    @Test
    void aProtocolErrorRepliesAfterTheCommandsBeforeItThenCloses() throws IOException {
        try (RawClient raw = new RawClient(server.port())) {
            raw.send("PING\r\n*1\r\n+PING\r\nPING\r\n");
            assertThat(raw.readReply()).isEqualTo("PONG");
            assertThat(raw.readReply()).isEqualTo(new RawClient.ErrorReply("ERR Protocol error: expected '$', got '+'"));
            assertThat(raw.closedByServer()).isTrue();
        }
        assertThat(server.stats().protocolErrors()).isEqualTo(1);
        try (Jedis jedis = jedis()) {
            assertThat(jedis.ping()).as("other clients are unaffected").isEqualTo("PONG");
        }
    }

    @Test
    void anOversizedBulkIsAProtocolError() throws IOException {
        try (RawClient raw = new RawClient(server.port())) {
            raw.send("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$999999999\r\n");
            assertThat(raw.readReply()).isEqualTo(new RawClient.ErrorReply("ERR Protocol error: invalid bulk length"));
            assertThat(raw.closedByServer()).isTrue();
        }
    }

    @Test
    void connectionCountsTrackOpenAndClose() throws Exception {
        try (Jedis a = jedis(); Jedis b = jedis()) {
            a.ping();
            b.ping();
            assertThat(server.stats().connectedClients()).isEqualTo(2);
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (server.stats().connectedClients() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(server.stats().connectedClients()).isZero();
    }

    static byte[] concat(byte[]... parts) {
        int length = 0;
        for (byte[] p : parts) {
            length += p.length;
        }
        byte[] all = new byte[length];
        int at = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, all, at, p.length);
            at += p.length;
        }
        return all;
    }
}
