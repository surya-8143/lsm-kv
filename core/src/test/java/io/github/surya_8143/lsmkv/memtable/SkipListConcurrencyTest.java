package io.github.surya_8143.lsmkv.memtable;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * One writer and several lock-free readers on the same {@link SkipList}. These runs can't prove the
 * memory-model argument in {@code SkipList}'s documentation, but they catch a broken publication
 * order (a reader reaching a half-linked node, or skipping a node that was fully inserted).
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class SkipListConcurrencyTest {

    private static final int READERS = 4;

    @Test
    void readersSeeEveryCompletedInsertInOrder() throws Exception {
        int n = 200_000;
        int[] order = shuffled(n, new SplittableRandom(7));
        SkipList list = new SkipList(new SplittableRandom(11));
        // The writer publishes how many inserts have completed; readers check only those.
        AtomicInteger completed = new AtomicInteger();
        AtomicBoolean done = new AtomicBoolean();

        List<Callable<Integer>> tasks = new ArrayList<>();
        tasks.add(() -> {
            for (int i = 0; i < n; i++) {
                list.put(key(order[i]), value(order[i]));
                completed.set(i + 1);
            }
            done.set(true);
            return n;
        });
        for (int r = 0; r < READERS; r++) {
            SplittableRandom random = new SplittableRandom(100 + r);
            tasks.add(() -> {
                int checks = 0;
                while (!done.get() || checks == 0) {
                    int upTo = completed.get();
                    if (upTo > 0) {
                        int k = order[random.nextInt(upTo)];
                        Value found = list.get(key(k));
                        assertThat(found).as("completed insert of %d", k).isEqualTo(value(k));
                        SkipList.Node ceiling = list.seekCeiling(key(k));
                        assertThat(ceiling).isNotNull();
                        assertThat(ceiling.key()).isEqualTo(key(k));
                    }
                    if (++checks % 2_000 == 0) {
                        checkFullWalk(list, order, completed.get());
                    }
                }
                return checks;
            });
        }
        runAll(tasks);

        list.checkInvariants();
        assertThat(list.size()).isEqualTo(n);
    }

    @Test
    void overwritesAreSeenInOrderAndNeverTorn() throws Exception {
        int keys = 64;
        int rounds = 20_000;
        SkipList list = new SkipList(new SplittableRandom(3));
        for (int k = 0; k < keys; k++) {
            list.put(key(k), counter(0));
        }
        AtomicBoolean done = new AtomicBoolean();

        List<Callable<Integer>> tasks = new ArrayList<>();
        tasks.add(() -> {
            for (int round = 1; round <= rounds; round++) {
                for (int k = 0; k < keys; k++) {
                    list.put(key(k), counter(round));
                }
            }
            done.set(true);
            return rounds;
        });
        for (int r = 0; r < READERS; r++) {
            SplittableRandom random = new SplittableRandom(200 + r);
            tasks.add(() -> {
                long[] lastSeen = new long[keys];
                int reads = 0;
                while (!done.get() || reads == 0) {
                    int k = random.nextInt(keys);
                    long seen = decode(list.get(key(k)));
                    assertThat(seen).as("key %d went backwards", k).isGreaterThanOrEqualTo(lastSeen[k]);
                    lastSeen[k] = seen;
                    reads++;
                    if (reads % 1_000 == 0) {
                        // An iterator's values never go backwards either, and every key is there.
                        MemTableIterator it = new MemTableIterator(list);
                        int count = 0;
                        for (it.seekToFirst(); it.isValid(); it.next()) {
                            int key = ByteBuffer.wrap(it.key()).getInt();
                            long value = decode(it.value());
                            assertThat(value).isGreaterThanOrEqualTo(lastSeen[key]);
                            lastSeen[key] = value;
                            count++;
                        }
                        assertThat(count).isEqualTo(keys);
                    }
                }
                return reads;
            });
        }
        runAll(tasks);

        for (int k = 0; k < keys; k++) {
            assertThat(decode(list.get(key(k)))).isEqualTo(rounds);
        }
        list.checkInvariants();
    }

    /** Walks level 0: keys strictly increase and every insert completed before the walk is present. */
    private static void checkFullWalk(SkipList list, int[] order, int completedBefore) {
        boolean[] seen = new boolean[order.length];
        byte[] previous = null;
        for (SkipList.Node node = list.first(); node != null; node = node.next(0)) {
            if (previous != null) {
                assertThat(Bytes.compare(previous, node.key())).as("level 0 out of order").isNegative();
            }
            previous = node.key();
            seen[ByteBuffer.wrap(node.key()).getInt()] = true;
        }
        for (int i = 0; i < completedBefore; i++) {
            assertThat(seen[order[i]]).as("completed insert of %d missing from the walk", order[i]).isTrue();
        }
    }

    private static void runAll(List<Callable<Integer>> tasks) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(tasks.size());
        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (Callable<Integer> task : tasks) {
                futures.add(pool.submit(task));
            }
            for (Future<Integer> future : futures) {
                assertThat(future.get(110, TimeUnit.SECONDS)).isPositive();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static int[] shuffled(int n, SplittableRandom random) {
        int[] order = new int[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
        }
        for (int i = n - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            int tmp = order[i];
            order[i] = order[j];
            order[j] = tmp;
        }
        return order;
    }

    private static byte[] key(int k) {
        return ByteBuffer.allocate(4).putInt(k).array();
    }

    private static Value value(int k) {
        return Value.put(ByteBuffer.allocate(4).putInt(~k).array());
    }

    private static Value counter(long n) {
        return Value.put(ByteBuffer.allocate(8).putLong(n).array());
    }

    private static long decode(Value value) {
        assertThat(value).isNotNull();
        assertThat(value.bytes()).hasSize(8);
        return ByteBuffer.wrap(value.bytes()).getLong();
    }
}
