package io.github.surya_8143.lsmkv.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * Reads on the leader are linearizable: once a write is acknowledged, every read that starts later,
 * on any connection, sees it or something newer. Followers don't serve reads at all.
 */
@Timeout(120)
class LinearizableReadIT {

    @TempDir
    Path dir;

    private TestCluster cluster;
    private int leader;

    @BeforeEach
    void start() throws IOException {
        cluster = TestCluster.start(dir, 3, Duration.ofSeconds(5));
        leader = cluster.awaitLeader(Duration.ofSeconds(10));
    }

    @AfterEach
    void stop() throws IOException {
        cluster.close();
    }

    @Test
    void aReadThatStartsAfterAnAcknowledgedWriteSeesIt() throws Exception {
        AtomicLong acknowledged = new AtomicLong(-1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        int writes = 1_500;
        threads.add(new Thread(() -> {
            try (Jedis jedis = cluster.jedis(leader)) {
                for (long i = 0; i < writes; i++) {
                    assertThat(jedis.set("counter", Long.toString(i))).isEqualTo("OK");
                    acknowledged.set(i);
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        }, "writer"));
        long[] readsDone = new long[3];
        for (int r = 0; r < readsDone.length; r++) {
            int reader = r;
            threads.add(new Thread(() -> {
                try (Jedis jedis = cluster.jedis(leader)) {
                    long lastSeen = -1;
                    while (acknowledged.get() < writes - 1 && failure.get() == null) {
                        long before = acknowledged.get();
                        String value = jedis.get("counter");
                        long seen = value == null ? -1 : Long.parseLong(value);
                        assertThat(seen).as("a read started after write %d was acknowledged", before)
                                .isGreaterThanOrEqualTo(before);
                        assertThat(seen).as("reads on one connection never go back").isGreaterThanOrEqualTo(lastSeen);
                        lastSeen = seen;
                        readsDone[reader]++;
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "reader-" + r));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) {
            t.join(90_000);
        }
        assertThat(failure.get()).isNull();
        for (long n : readsDone) {
            assertThat(n).as("each reader read while the writer wrote").isPositive();
        }
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.get("counter")).isEqualTo(Long.toString(writes - 1));
        }
    }

    @Test
    void followersRedirectReadsInsteadOfServingThemStale() throws Exception {
        try (Jedis jedis = cluster.jedis(leader)) {
            assertThat(jedis.set("k", "v")).isEqualTo("OK");
        }
        cluster.awaitApplied(cluster.node(leader).status().lastIndex(), Duration.ofSeconds(10));
        String leaderAddress = TestCluster.HOST + ":" + cluster.clientPort(leader);
        for (int id = 1; id <= 3; id++) {
            if (id == leader) {
                continue;
            }
            assertThat(TestCluster.contents(cluster.node(id))).as("node %d holds the data", id).containsEntry("k", "v");
            try (Jedis jedis = cluster.jedis(id)) {
                for (Runnable read : List.<Runnable>of(() -> jedis.get("k"), () -> jedis.mget("k"),
                        () -> jedis.exists("k"))) {
                    assertThatThrownBy(read::run).isInstanceOf(JedisDataException.class)
                            .hasMessage("NOTLEADER " + leaderAddress);
                }
            }
        }
    }
}
