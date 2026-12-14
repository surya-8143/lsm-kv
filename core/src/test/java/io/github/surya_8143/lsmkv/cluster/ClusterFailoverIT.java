package io.github.surya_8143.lsmkv.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * The leader is stopped while clients write: a new leader takes over, every acknowledged write
 * survives, and the old leader, restarted, catches up to the same contents.
 *
 * <p>Several clients write at once, each its own share of the keys. A single client would wait for
 * two fsyncs per write in turn, and how long that takes depends on the disk (over 18 ms per write on
 * GitHub's Windows runners); concurrent writes share fsyncs, as real clients' writes would.
 */
@Timeout(180)
class ClusterFailoverIT {

    private static final int KEYS = 10_000;
    private static final int CLIENTS = 32;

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
    void everyAcknowledgedWriteSurvivesTheLeadersFailure() throws Exception {
        cluster = TestCluster.start(dir, 3, Duration.ofSeconds(2));
        int oldLeader = cluster.awaitLeader(Duration.ofSeconds(10));

        AtomicInteger acknowledged = new AtomicInteger();
        AtomicReference<Throwable> clientFailure = new AtomicReference<>();
        List<RetryingClient> clients = new ArrayList<>();
        List<Thread> writers = new ArrayList<>();
        for (int c = 0; c < CLIENTS; c++) {
            RetryingClient client = new RetryingClient(cluster, oldLeader);
            int first = c;
            clients.add(client);
            writers.add(Thread.ofPlatform().name("failover-writer-" + c).start(() -> {
                try {
                    for (int i = first; i < KEYS; i += CLIENTS) {
                        client.set("key" + i, "value" + i);
                        acknowledged.incrementAndGet();
                    }
                } catch (Throwable t) {
                    clientFailure.compareAndSet(null, t);
                }
            }));
        }

        TestCluster.await(() -> acknowledged.get() >= KEYS / 3 || clientFailure.get() != null, Duration.ofSeconds(60),
                "a third of the writes");
        long stoppedAt = System.nanoTime();
        cluster.stop(oldLeader);
        int newLeader = cluster.awaitLeader(Duration.ofSeconds(10));
        Duration election = Duration.ofNanos(System.nanoTime() - stoppedAt);
        assertThat(newLeader).isNotEqualTo(oldLeader);
        assertThat(election).as("time to elect a new leader").isLessThan(Duration.ofSeconds(2));

        long joinDeadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        for (Thread w : writers) {
            w.join(Math.max(1, (joinDeadline - System.nanoTime()) / 1_000_000));
        }
        int retries = 0;
        for (RetryingClient c : clients) {
            c.close();
            retries += c.retries();
        }
        assertThat(clientFailure.get()).isNull();
        assertThat(writers).noneMatch(Thread::isAlive);
        assertThat(acknowledged.get()).isEqualTo(KEYS);
        assertThat(retries).as("the clients had to retry during the failover").isPositive();

        try (Jedis jedis = cluster.jedis(newLeader)) {
            for (int i = 0; i < KEYS; i++) {
                assertThat(jedis.get("key" + i)).as("key%d", i).isEqualTo("value" + i);
            }
        }

        cluster.restart(oldLeader);
        long last = cluster.node(newLeader).status().lastIndex();
        cluster.awaitApplied(last, Duration.ofSeconds(30));
        var expected = TestCluster.contents(cluster.node(newLeader));
        assertThat(expected).hasSize(KEYS);
        for (ClusterNode n : cluster.running()) {
            assertThat(TestCluster.contents(n)).as("node %d", n.id()).isEqualTo(expected);
        }
        System.out.printf("failover: new leader %d elected %d ms after stopping %d; %d clients, %d retries%n",
                newLeader, election.toMillis(), oldLeader, CLIENTS, retries);
    }

    /**
     * A client the way a real one should behave: it follows {@code -NOTLEADER host:port}, and on
     * {@code NOTLEADER unknown}, a timeout or a dead connection it waits a little and tries the next
     * node. SET is idempotent, so retrying a write that may have taken effect is safe.
     */
    static final class RetryingClient implements AutoCloseable {
        private final TestCluster cluster;
        private final List<Integer> ids = new ArrayList<>();
        private int target;
        private Jedis jedis;
        private int retries;

        RetryingClient(TestCluster cluster, int firstTarget) {
            this.cluster = cluster;
            for (int id = 1; id <= cluster.size(); id++) {
                ids.add(id);
            }
            this.target = firstTarget;
        }

        void set(String key, String value) throws InterruptedException {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (true) {
                try {
                    if (jedis == null) {
                        jedis = cluster.jedis(target);
                    }
                    String reply = jedis.set(key, value);
                    if (!"OK".equals(reply)) {
                        throw new AssertionError("SET replied " + reply);
                    }
                    return;
                } catch (JedisDataException e) {
                    String m = String.valueOf(e.getMessage());
                    if (m.startsWith("NOTLEADER ") && !m.equals("NOTLEADER unknown")) {
                        switchTo(portOwner(Integer.parseInt(m.substring(m.lastIndexOf(':') + 1))));
                    } else if (m.startsWith("NOTLEADER") || m.startsWith("TIMEOUT") || m.startsWith("ERR cluster")) {
                        backOffAndRotate();
                    } else {
                        throw e;
                    }
                } catch (JedisConnectionException e) {
                    backOffAndRotate();
                }
                retries++;
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("no node accepted " + key + " for 30 s");
                }
            }
        }

        int retries() {
            return retries;
        }

        private int portOwner(int port) {
            for (int id : ids) {
                if (cluster.clientPort(id) == port) {
                    return id;
                }
            }
            throw new AssertionError("no node has client port " + port);
        }

        private void switchTo(int id) {
            closeConnection();
            target = id;
        }

        private void backOffAndRotate() throws InterruptedException {
            closeConnection();
            Thread.sleep(50);
            target = ids.get((ids.indexOf(target) + 1) % ids.size());
        }

        private void closeConnection() {
            if (jedis != null) {
                try {
                    jedis.close();
                } catch (RuntimeException ignored) {
                    // The connection is already broken.
                }
                jedis = null;
            }
        }

        @Override
        public void close() {
            closeConnection();
        }
    }
}
