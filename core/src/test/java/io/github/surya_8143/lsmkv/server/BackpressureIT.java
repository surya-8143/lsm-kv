package io.github.surya_8143.lsmkv.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;

/**
 * A client that sends requests but never reads the replies must not make the server buffer without
 * bound, nor slow down anyone else. The limits are lowered here (the defaults are 32 and 256 MiB) so
 * the tests move little data.
 */
class BackpressureIT {

    @TempDir
    Path dir;

    private EventLoopServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop();
            assertThat(server.failure()).isNull();
        }
    }

    private Jedis jedis() {
        return new Jedis("127.0.0.1", server.port(), 10_000);
    }

    @Test
    void aClientThatNeverReadsIsPausedAndOthersAreStillServed() throws Exception {
        int soft = 1 << 20;
        int hard = 4 << 20;
        server = EventLoopServer.start(ServerConfig.defaults(dir).withPort(0).withOutputLimits(soft, hard));
        byte[] big = new byte[1 << 20];
        new Random(7).nextBytes(big);
        try (Jedis jedis = jedis()) {
            jedis.set("big".getBytes(StandardCharsets.UTF_8), big);
        }
        int gets = 200;
        try (RawClient hog = new RawClient(server.port(), 64 * 1024)) {
            ByteArrayOutputStream wire = new ByteArrayOutputStream();
            for (int i = 0; i < gets; i++) {
                wire.writeBytes(RawClient.command("GET", "big"));
            }
            long before = server.stats().commandsProcessed();
            hog.send(wire.toByteArray());

            // 200 MiB of replies were asked for. Without backpressure the server would run every GET and
            // queue their replies, pass the 4 MiB hard limit and close the hog; instead it runs only what
            // the sockets' buffers and the 1 MiB soft limit hold, then waits.
            long ran = settled(server.stats()::commandsProcessed) - before;
            System.out.printf("BackpressureIT: the server ran %d of %d GETs before the client read anything%n", ran, gets);
            assertThat(ran).as("GETs run while the client reads nothing").isPositive().isLessThan(gets);
            assertThat(server.stats().clientsClosedForOutput()).isZero();

            assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
                try (Jedis other = jedis()) {
                    for (int i = 0; i < 500; i++) {
                        other.set("k" + i, "v" + i);
                        assertThat(other.get("k" + i)).isEqualTo("v" + i);
                    }
                }
            }, "another client must not wait for the stalled one");

            for (int i = 0; i < gets; i++) {
                assertThat((byte[]) hog.readReply()).as("reply %d", i).isEqualTo(big);
            }
        }
        assertThat(server.stats().clientsClosedForOutput()).isZero();
    }

    @Test
    void aClientWhoseUnreadRepliesPassTheHardLimitIsClosed() throws Exception {
        server = EventLoopServer.start(ServerConfig.defaults(dir).withPort(0).withOutputLimits(64 << 10, 256 << 10));
        // One GET of a value far bigger than the hard limit: MGET and RANGE replies are capped at the
        // hard limit by the command handler, but a single value can't be split.
        byte[] big = new byte[4_000_000];
        try (Jedis jedis = jedis()) {
            jedis.set("big".getBytes(StandardCharsets.UTF_8), big);
        }
        try (RawClient hog = new RawClient(server.port(), 16 * 1024)) {
            hog.send(RawClient.command("GET", "big"));
            awaitValue(server.stats()::clientsClosedForOutput, 1);
            long received = hog.drainUntilClosed();
            assertThat(received).as("the 4 MB reply was cut off").isLessThan(big.length);
        }
        try (Jedis jedis = jedis()) {
            assertThat(jedis.ping()).isEqualTo("PONG");
        }
    }

    @Test
    void anMgetPastTheReplyLimitIsRefusedNotBuilt() throws Exception {
        server = EventLoopServer.start(ServerConfig.defaults(dir).withPort(0).withOutputLimits(64 << 10, 256 << 10));
        try (Jedis jedis = jedis()) {
            jedis.set("big".getBytes(StandardCharsets.UTF_8), new byte[200_000]);
        }
        try (RawClient client = new RawClient(server.port())) {
            client.send(RawClient.command("MGET", "big", "big"));
            assertThat(client.readReply()).isEqualTo(
                    new RawClient.ErrorReply("ERR MGET reply would exceed 262144 bytes; ask for fewer keys"));
            client.send(RawClient.command("MGET", "big"));
            assertThat((List<?>) client.readReply()).hasSize(1);
        }
        assertThat(server.stats().clientsClosedForOutput()).isZero();
    }

    /** Waits until {@code counter} stops changing for a second, and returns its value. */
    private static long settled(LongSupplier counter) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        long value = counter.getAsLong();
        long stableSince = System.nanoTime();
        while (System.nanoTime() < deadline) {
            Thread.sleep(50);
            long now = counter.getAsLong();
            if (now != value) {
                value = now;
                stableSince = System.nanoTime();
            } else if (System.nanoTime() - stableSince > TimeUnit.SECONDS.toNanos(1)) {
                return value;
            }
        }
        throw new AssertionError("counter never settled; last value " + value);
    }

    private static void awaitValue(LongSupplier counter, long expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (counter.getAsLong() != expected) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("expected " + expected + ", still " + counter.getAsLong());
            }
            Thread.sleep(10);
        }
    }
}
