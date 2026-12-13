package io.github.surya_8143.lsmkv.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;

/** A follower that was down while the others went on catches up when it returns. */
@Timeout(180)
class FollowerCatchUpIT {

    @TempDir
    Path dir;

    private TestCluster cluster;

    @AfterEach
    void stop() throws IOException {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void aFollowerThatMissedThousandsOfWritesCatchesUp() throws Exception {
        cluster = TestCluster.start(dir, 3, Duration.ofSeconds(5));
        int leader = cluster.awaitLeader(Duration.ofSeconds(10));
        int follower = leader % 3 + 1;
        write(leader, 0, 500);
        cluster.awaitApplied(cluster.node(leader).status().lastIndex(), Duration.ofSeconds(10));

        cluster.stop(follower);
        // About 3 MB the follower misses: more than one AppendEntries message (1 MiB) can carry.
        write(leader, 500, 3_500);
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.del("key0", "key1")).isEqualTo(2);
        }

        cluster.restart(follower);
        long last = cluster.node(leader).status().lastIndex();
        cluster.awaitApplied(last, Duration.ofSeconds(60));
        var expected = TestCluster.contents(cluster.node(leader));
        assertThat(expected).hasSize(3_498).doesNotContainKey("key0");
        assertThat(TestCluster.contents(cluster.node(follower))).isEqualTo(expected);
        assertThat(cluster.node(follower).status().commit()).isGreaterThanOrEqualTo(last);
    }

    @Test
    void theWholeClusterRestartsWithEverythingAcknowledged() throws Exception {
        cluster = TestCluster.start(dir, 3, Duration.ofSeconds(5));
        int leader = cluster.awaitLeader(Duration.ofSeconds(10));
        write(leader, 0, 1_000);
        for (int id = 1; id <= 3; id++) {
            cluster.stop(id);
        }
        for (int id = 1; id <= 3; id++) {
            cluster.restart(id);
        }
        int newLeader = cluster.awaitLeader(Duration.ofSeconds(10));
        try (Jedis jedis = cluster.jedis(newLeader)) {
            for (int i = 0; i < 1_000; i++) {
                assertThat(jedis.get("key" + i)).isEqualTo(value(i));
            }
        }
        cluster.awaitApplied(cluster.node(newLeader).status().lastIndex(), Duration.ofSeconds(10));
        for (ClusterNode n : cluster.running()) {
            assertThat(TestCluster.contents(n)).as("node %d", n.id()).hasSize(1_000);
        }
    }

    private void write(int leader, int from, int to) {
        try (Jedis jedis = cluster.jedis(leader)) {
            Pipeline p = jedis.pipelined();
            List<Response<String>> replies = new ArrayList<>();
            for (int i = from; i < to; i++) {
                replies.add(p.set("key" + i, value(i)));
            }
            p.sync();
            for (Response<String> r : replies) {
                assertThat(r.get()).isEqualTo("OK");
            }
        }
    }

    private static String value(int i) {
        return "value-" + i + "-" + "x".repeat(1_000);
    }
}
