package io.github.surya_8143.lsmkv.cli;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.testkit.ChildJvm;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * Runs the jar Maven just packaged, the way the README tells people to: {@code java -jar}. Failsafe
 * passes the jar's path and the project version (see core/pom.xml).
 */
class PackagedJarIT {

    private static final Pattern READY = Pattern.compile("lsm-kv serving .* on [^ ]+:(\\d+) .*");
    private static final Pattern NODE_READY = Pattern.compile("lsm-kv node (\\d+) serving .* on [^ ]+:(\\d+) \\(raft .*");

    @TempDir
    Path dir;

    @Test
    void theJarRunsTheServerAndReportsTheProjectVersion() throws Exception {
        Path jar = Path.of(System.getProperty("lsmkv.jar"));
        String version = System.getProperty("lsmkv.version");
        assertThat(jar).as("packaged jar").isRegularFile();
        assertThat(version).isNotBlank();

        Process child = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m", "-jar",
                        jar.toString(), "server", "--dir", dir.resolve("db").toString(), "--port", "0")
                .redirectErrorStream(true)
                .start();
        try {
            BufferedReader out = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8));
            int port = awaitReady(out);
            Thread.ofPlatform().daemon().start(() -> out.lines().forEach(line -> { }));
            try (Jedis jedis = new Jedis("127.0.0.1", port, 10_000)) {
                assertThat(jedis.set("k", "v")).isEqualTo("OK");
                assertThat(jedis.get("k")).isEqualTo("v");
                assertThat(jedis.info("server").lines()).contains("lsmkv_version:" + version);
            }
        } finally {
            ChildJvm.kill(child);
            child.waitFor(30, TimeUnit.SECONDS);
        }
        try (var files = Files.list(dir.resolve("db"))) {
            assertThat(files.toList()).as("files the server wrote").isNotEmpty();
        }
    }

    /** The README's cluster demo, as separate processes: kill -9 the leader, keep writing, bring it back. */
    @Test
    @Timeout(240)
    void threeJarProcessesKeepServingWhenTheLeaderIsKilled() throws Exception {
        List<JarNode> nodes = startCluster();
        try {
            JarNode leader = awaitLeader(nodes, Duration.ofSeconds(30));
            try (Jedis jedis = leader.jedis()) {
                for (int i = 0; i < 100; i++) {
                    assertThat(jedis.set("before" + i, "v" + i)).isEqualTo("OK");
                }
            }

            leader.kill();
            List<JarNode> survivors = nodes.stream().filter(n -> n != leader).toList();
            JarNode next = awaitLeader(survivors, Duration.ofSeconds(20));
            try (Jedis jedis = next.jedis()) {
                assertThat(jedis.get("before99")).as("acknowledged before the kill").isEqualTo("v99");
                for (int i = 0; i < 100; i++) {
                    assertThat(jedis.set("after" + i, "v" + i)).isEqualTo("OK");
                }
            }
            long applied = Long.parseLong(next.info().get("last_applied"));

            leader.start();
            await(Duration.ofSeconds(30), () -> leader.info(), info -> String.valueOf(next.id).equals(info.get("leader_id"))
                    && Long.parseLong(info.getOrDefault("last_applied", "0")) >= applied, "the old leader to catch up", nodes);
            try (Jedis jedis = leader.jedis()) {
                assertThatThrownBy(() -> jedis.get("after99")).isInstanceOf(JedisDataException.class)
                        .hasMessage("NOTLEADER 127.0.0.1:" + next.clientPort);
            }
        } finally {
            for (JarNode n : nodes) {
                n.kill();
            }
        }
    }

    /** Starts three nodes on free ports, trying other ports if one was taken in the meantime. */
    private List<JarNode> startCluster() throws Exception {
        for (int attempt = 1; ; attempt++) {
            int[] ports = freePorts(6);
            StringJoiner peers = new StringJoiner(",");
            for (int id = 1; id <= 3; id++) {
                peers.add(id + "=127.0.0.1:" + ports[2 * id - 2] + "/" + ports[2 * id - 1]);
            }
            List<JarNode> nodes = new ArrayList<>();
            for (int id = 1; id <= 3; id++) {
                nodes.add(new JarNode(id, ports[2 * id - 1], peers.toString(), dir.resolve("try" + attempt).resolve("n" + id)));
            }
            try {
                for (JarNode n : nodes) {
                    n.start();
                }
                return nodes;
            } catch (PortTaken e) {
                for (JarNode n : nodes) {
                    n.kill();
                }
                if (attempt == 5) {
                    throw new AssertionError("no free ports after 5 tries", e);
                }
            }
        }
    }

    private static int[] freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            int[] ports = new int[count];
            for (int i = 0; i < count; i++) {
                ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                sockets.add(s);
                ports[i] = s.getLocalPort();
            }
            return ports;
        } finally {
            for (ServerSocket s : sockets) {
                s.close();
            }
        }
    }

    private static JarNode awaitLeader(List<JarNode> candidates, Duration timeout) throws Exception {
        JarNode[] found = new JarNode[1];
        await(timeout, () -> {
            for (JarNode n : candidates) {
                if ("leader".equals(n.info().get("role"))) {
                    found[0] = n;
                    return Map.of();
                }
            }
            found[0] = null;
            return Map.of();
        }, info -> found[0] != null, "a leader among " + candidates, candidates);
        return found[0];
    }

    private interface Probe {
        Map<String, String> get() throws Exception;
    }

    private static void await(Duration timeout, Probe probe, Predicate<Map<String, String>> done,
            String what, List<JarNode> nodes) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        Map<String, String> last = Map.of();
        while (System.nanoTime() < deadline) {
            last = probe.get();
            if (done.test(last)) {
                return;
            }
            Thread.sleep(50);
        }
        StringBuilder report = new StringBuilder("timed out waiting for " + what + "; last saw " + last);
        for (JarNode n : nodes) {
            report.append("\nnode ").append(n.id).append(" printed ").append(n.output);
        }
        throw new AssertionError(report.toString());
    }

    /** One {@code java -jar lsm-kv.jar node} process. */
    private static final class JarNode {
        final int id;
        final int clientPort;
        final String peers;
        final Path dir;
        final List<String> output = Collections.synchronizedList(new ArrayList<>());
        Process process;

        JarNode(int id, int clientPort, String peers, Path dir) {
            this.id = id;
            this.clientPort = clientPort;
            this.peers = peers;
            this.dir = dir;
        }

        void start() throws Exception {
            process = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m", "-jar",
                            System.getProperty("lsmkv.jar"), "node", "--id", String.valueOf(id), "--peers", peers,
                            "--dir", dir.toString(), "--tick-ms", "40")
                    .redirectErrorStream(true)
                    .start();
            BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
            for (String line; (line = out.readLine()) != null; ) {
                output.add(line);
                Matcher m = NODE_READY.matcher(line);
                if (m.matches()) {
                    assertThat(Integer.parseInt(m.group(1))).isEqualTo(id);
                    assertThat(Integer.parseInt(m.group(2))).isEqualTo(clientPort);
                    Thread.ofPlatform().daemon().start(() -> out.lines().forEach(output::add));
                    return;
                }
            }
            String printed = String.join("\n", output);
            if (printed.contains("BindException") || printed.contains("already in use")) {
                throw new PortTaken(printed);
            }
            throw new AssertionError("node " + id + " exited before it was ready; it printed " + output);
        }

        /** {@code INFO cluster} as a map, or an empty map if the node doesn't answer. */
        Map<String, String> info() {
            Map<String, String> fields = new HashMap<>();
            try (Jedis jedis = new Jedis("127.0.0.1", clientPort, 2_000)) {
                for (String line : jedis.info("cluster").split("\r?\n")) {
                    int colon = line.indexOf(':');
                    if (colon > 0) {
                        fields.put(line.substring(0, colon), line.substring(colon + 1).strip());
                    }
                }
            } catch (RuntimeException down) {
                return Map.of();
            }
            return fields;
        }

        Jedis jedis() {
            return new Jedis("127.0.0.1", clientPort, 10_000);
        }

        void kill() throws InterruptedException {
            if (process != null) {
                ChildJvm.kill(process);
                assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("node " + id + " exited").isTrue();
            }
        }

        @Override
        public String toString() {
            return "node " + id;
        }
    }

    private static final class PortTaken extends Exception {
        private static final long serialVersionUID = 1L;

        PortTaken(String output) {
            super(output);
        }
    }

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
}
