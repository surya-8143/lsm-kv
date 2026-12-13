package io.github.surya_8143.lsmkv.cluster;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;
import redis.clients.jedis.commands.ProtocolCommand;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.util.SafeEncoder;

/** Three nodes in this JVM, over real TCP, driven through Jedis and raw sockets. */
@Timeout(120)
class ClusterIT {

    private static final Duration WITHIN = Duration.ofSeconds(10);
    private static final ProtocolCommand RANGE = () -> SafeEncoder.encode("RANGE");

    @TempDir
    Path dir;

    private TestCluster cluster;
    private int leader;

    @BeforeEach
    void start() throws IOException {
        cluster = TestCluster.start(dir, 3, Duration.ofSeconds(5));
        leader = cluster.awaitLeader(WITHIN);
    }

    @AfterEach
    void stop() throws IOException {
        cluster.close();
    }

    private int follower() {
        return leader % 3 + 1;
    }

    @Test
    void writesThroughTheLeaderReachEveryNode() {
        try (Jedis jedis = cluster.jedis(leader)) {
            for (int i = 0; i < 500; i++) {
                assertThat(jedis.set("key" + i, "value" + i)).isEqualTo("OK");
            }
            Pipeline p = jedis.pipelined();
            List<Response<String>> replies = new ArrayList<>();
            for (int i = 500; i < 1_000; i++) {
                replies.add(p.set("key" + i, "value" + i));
            }
            p.sync();
            for (Response<String> r : replies) {
                assertThat(r.get()).isEqualTo("OK");
            }
            assertThat(jedis.get("key999")).isEqualTo("value999");
        }
        long last = cluster.node(leader).status().lastIndex();
        cluster.awaitApplied(last, WITHIN);
        TreeMap<String, String> expected = TestCluster.contents(cluster.node(leader));
        assertThat(expected).hasSize(1_000).containsEntry("key0", "value0");
        for (ClusterNode n : cluster.running()) {
            assertThat(TestCluster.contents(n)).as("node %d", n.id()).isEqualTo(expected);
        }
    }

    @Test
    void followersRedirectToTheLeader() {
        String leaderAddress = TestCluster.HOST + ":" + cluster.clientPort(leader);
        try (Jedis jedis = cluster.jedis(follower())) {
            assertThatThrownBy(() -> jedis.set("a", "1")).isInstanceOf(JedisDataException.class)
                    .hasMessage("NOTLEADER " + leaderAddress);
            assertThatThrownBy(() -> jedis.get("a")).isInstanceOf(JedisDataException.class)
                    .hasMessage("NOTLEADER " + leaderAddress);
            assertThat(jedis.ping()).as("local commands still work").isEqualTo("PONG");
            String info = jedis.info();
            assertThat(info).contains("role:follower\r\n", "# Cluster\r\n", "leader:" + leaderAddress + "\r\n",
                    "leader_id:" + leader + "\r\n");
        }
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.info("cluster")).contains("role:leader", "node_id:" + leader, "commit_index:",
                    "last_applied:", "term:").doesNotContain("# Server");
        }
    }

    @Test
    void writeCommandsKeepTheirSingleNodeMeaning() {
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.set("k", "1")).isEqualTo("OK");
            assertThat(jedis.set("k", "2", SetParams.setParams().nx())).isNull();
            assertThat(jedis.mset("a", "1", "b", "2")).isEqualTo("OK");
            assertThat(jedis.del("a", "zz", "a")).isEqualTo(1);
            assertThat(jedis.exists("a", "b", "b")).isEqualTo(2);
            assertThat(jedis.mget("k", "a", "b")).containsExactly("1", null, "2");
            assertThatThrownBy(() -> jedis.set("\0secret", "x")).isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("reserved");
            assertThatThrownBy(() -> jedis.get("\0raft/applied")).isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("reserved");
            assertThatThrownBy(() -> jedis.sendCommand(RANGE, "a")).isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("wrong number of arguments");
            @SuppressWarnings("unchecked")
            List<byte[]> range = (List<byte[]>) jedis.sendCommand(RANGE, "-", "+");
            assertThat(range.stream().map(b -> new String(b, ISO_8859_1)).toList())
                    .as("the applied index stays hidden").containsExactly("b", "2", "k", "1");
        }
    }

    @Test
    void pipelinedRepliesComeBackInOrderAndReadsSeeTheConnectionsOwnWrites() throws IOException {
        StringBuilder request = new StringBuilder();
        StringBuilder expected = new StringBuilder();
        for (int i = 0; i < 300; i++) {
            request.append(command("SET", "p", Integer.toString(i)));
            expected.append("+OK\r\n");
            request.append(command("GET", "p"));
            expected.append("$").append(Integer.toString(i).length()).append("\r\n").append(i).append("\r\n");
            request.append(command("PING"));
            expected.append("+PONG\r\n");
            request.append(command("SET", "\0bad", "x"));
            expected.append("-ERR keys starting with a zero byte are reserved in cluster mode\r\n");
        }
        request.append(command("DEL", "p", "nope"));
        expected.append(":1\r\n");
        request.append(command("QUIT"));
        expected.append("+OK\r\n");
        request.append(command("SET", "after-quit", "x"));
        try (Socket s = new Socket(TestCluster.HOST, cluster.clientPort(leader))) {
            s.setSoTimeout(20_000);
            OutputStream out = s.getOutputStream();
            out.write(request.toString().getBytes(ISO_8859_1));
            out.flush();
            InputStream in = new BufferedInputStream(s.getInputStream());
            String replies = new String(in.readAllBytes(), ISO_8859_1);
            assertThat(replies).isEqualTo(expected.toString());
        }
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.exists("after-quit")).as("nothing after QUIT runs").isFalse();
        }
    }

    @Test
    void aCommandBiggerThanALogRecordIsRefused() {
        try (Jedis jedis = cluster.jedis(leader)) {
            // MSET values each below the bulk limit, together past one log record.
            String chunk = "x".repeat(4 << 20);
            List<String> args = new ArrayList<>();
            for (int i = 0; i < 17; i++) {
                args.add("big" + i);
                args.add(chunk);
            }
            assertThatThrownBy(() -> jedis.mset(args.toArray(String[]::new))).isInstanceOf(JedisDataException.class)
                    .hasMessageContaining("the limit is");
            assertThat(jedis.set("small", "ok")).as("the node is still up").isEqualTo("OK");
        }
        assertThat(cluster.node(leader).status().running()).isTrue();
    }

    @Test
    void writeTimeoutsAndMissingQuorumAreReported() throws IOException {
        cluster.stop(follower());
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.set("two-of-three", "ok")).as("a majority is still there").isEqualTo("OK");
        }
        for (int id = 1; id <= 3; id++) {
            if (id != leader && cluster.isRunning(id)) {
                cluster.stop(id);
            }
        }
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThatThrownBy(() -> jedis.set("one-of-three", "x")).isInstanceOf(JedisDataException.class)
                    .satisfies(e -> assertThat(e.getMessage()).matches("TIMEOUT .*|NOTLEADER .*"));
        }
    }

    private static String command(String... args) {
        StringBuilder sb = new StringBuilder("*").append(args.length).append("\r\n");
        for (String a : args) {
            sb.append('$').append(a.getBytes(ISO_8859_1).length).append("\r\n").append(a).append("\r\n");
        }
        return sb.toString();
    }
}
