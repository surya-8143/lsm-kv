package io.github.surya_8143.lsmkv.server;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.cli.Main;
import io.github.surya_8143.lsmkv.testkit.ChildJvm;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.commands.ProtocolCommand;
import redis.clients.jedis.util.SafeEncoder;

/** Data written through the server is still there when the server comes back, after a stop or a kill. */
class ServerRestartIT {

    private static final ProtocolCommand RANGE = () -> SafeEncoder.encode("RANGE");
    private static final Pattern READY = Pattern.compile("lsm-kv serving .* on [^ ]+:(\\d+) .*");

    @TempDir
    Path dir;

    @ParameterizedTest
    @EnumSource(ServerConfig.Fsync.class)
    void writesSurviveAStopAndStart(ServerConfig.Fsync fsync) throws Exception {
        ServerConfig config = ServerConfig.defaults(dir).withPort(0).withFsync(fsync);
        EventLoopServer first = EventLoopServer.start(config);
        try (Jedis jedis = new Jedis("127.0.0.1", first.port(), 10_000)) {
            for (int batch = 0; batch < 20; batch++) {
                List<String> pairs = new ArrayList<>();
                for (int i = 0; i < 100; i++) {
                    int n = batch * 100 + i;
                    pairs.add(key(n));
                    pairs.add("v" + n);
                }
                jedis.mset(pairs.toArray(new String[0]));
            }
            for (int n = 0; n < 2_000; n += 10) {
                jedis.del(key(n));
                jedis.set(key(n + 1), "overwritten");
            }
        } finally {
            first.stop();
        }
        assertThat(first.failure()).isNull();

        EventLoopServer second = EventLoopServer.start(config);
        try (Jedis jedis = new Jedis("127.0.0.1", second.port(), 10_000)) {
            @SuppressWarnings("unchecked")
            List<byte[]> all = (List<byte[]>) jedis.sendCommand(RANGE, "-", "+", "LIMIT", "100000");
            assertThat(all).hasSize(2 * 1_800);
            for (int n = 0; n < 2_000; n++) {
                String expected = n % 10 == 0 ? null : n % 10 == 1 ? "overwritten" : "v" + n;
                assertThat(jedis.get(key(n))).as(key(n)).isEqualTo(expected);
            }
        } finally {
            second.stop();
        }
    }

    @ParameterizedTest
    @EnumSource(ServerConfig.Fsync.class)
    void acknowledgedWritesSurviveAKilledServer(ServerConfig.Fsync fsync) throws Exception {
        Process child = new ProcessBuilder(ChildJvm.command(List.of(), Main.class,
                "server", "--dir", dir.toString(), "--port", "0", "--fsync", fsync.toString()))
                .redirectErrorStream(true).start();
        int acknowledged = 0;
        try {
            BufferedReader out = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8));
            int port = awaitReady(out);
            Thread drain = Thread.ofPlatform().daemon().start(() -> out.lines().forEach(line -> { }));
            try (Jedis jedis = new Jedis("127.0.0.1", port, 10_000)) {
                for (int n = 0; n < 500; n++) {
                    assertThat(jedis.set(key(n), "v" + n)).isEqualTo("OK");
                    acknowledged++;
                }
                ChildJvm.kill(child);
            }
            assertThat(child.waitFor(30, TimeUnit.SECONDS)).isTrue();
            drain.join(TimeUnit.SECONDS.toMillis(30));
        } finally {
            ChildJvm.kill(child);
        }

        EventLoopServer reopened = EventLoopServer.start(ServerConfig.defaults(dir).withPort(0).withFsync(fsync));
        try (Jedis jedis = new Jedis("127.0.0.1", reopened.port(), 10_000)) {
            for (int n = 0; n < acknowledged; n++) {
                assertThat(jedis.get(key(n))).as(key(n)).isEqualTo("v" + n);
            }
        } finally {
            reopened.stop();
        }
        assertThat(acknowledged).isEqualTo(500);
    }

    /** Reads the child's output up to its "serving" line and returns the port it names. */
    private static int awaitReady(BufferedReader out) throws Exception {
        List<String> seen = new ArrayList<>();
        for (String line; (line = out.readLine()) != null; ) {
            Matcher m = READY.matcher(line);
            if (m.matches()) {
                return Integer.parseInt(m.group(1));
            }
            seen.add(line);
        }
        throw new AssertionError("the server exited before it was ready; it printed " + seen);
    }

    private static String key(int n) {
        return "key%05d".formatted(n);
    }
}
