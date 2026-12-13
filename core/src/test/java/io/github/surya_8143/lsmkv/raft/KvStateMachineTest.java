package io.github.surya_8143.lsmkv.raft;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.server.CommandHandler;
import io.github.surya_8143.lsmkv.server.RespWriter;
import io.github.surya_8143.lsmkv.server.ServerConfig;
import io.github.surya_8143.lsmkv.server.ServerStats;
import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KvStateMachineTest {

    @TempDir
    Path dir;

    private static byte[][] args(String... args) {
        byte[][] out = new byte[args.length][];
        for (int i = 0; i < args.length; i++) {
            out[i] = args[i].getBytes(ISO_8859_1);
        }
        return out;
    }

    private static LogEntry entry(long index, String... command) {
        return new LogEntry(index, 1, CommandCodec.encode(args(command)));
    }

    private static String text(byte[] reply) {
        return reply == null ? null : new String(reply, ISO_8859_1);
    }

    private static String apply(KvStateMachine sm, LogEntry e) throws IOException {
        return text(sm.apply(e));
    }

    /** The user's keys and values: everything except the reserved keys starting with a zero byte. */
    private static TreeMap<String, String> contents(KvStore store) throws IOException {
        TreeMap<String, String> out = new TreeMap<>();
        try (KvIterator it = store.scan(new byte[] {1}, null)) {
            while (it.hasNext()) {
                KvEntry e = it.next();
                out.put(new String(e.key(), ISO_8859_1), new String(e.value(), ISO_8859_1));
            }
        }
        return out;
    }

    @Test
    void appliesWritesWithRedisRepliesAndRemembersHowFarItGot() throws IOException {
        try (LsmStore store = LsmStore.open(dir, Options.forTesting())) {
            KvStateMachine sm = new KvStateMachine(store);
            assertThat(sm.lastApplied()).isZero();
            assertThat(apply(sm, entry(1, "SET", "a", "1"))).isEqualTo("+OK\r\n");
            assertThat(apply(sm, entry(2, "set", "a", "2", "nx"))).isEqualTo("$-1\r\n");
            assertThat(apply(sm, entry(3, "SET", "b", "2", "XX"))).isEqualTo("$-1\r\n");
            assertThat(apply(sm, entry(4, "MSET", "b", "2", "c", "3"))).isEqualTo("+OK\r\n");
            assertThat(apply(sm, entry(5, "DEL", "a", "b", "b", "zz"))).isEqualTo(":2\r\n");
            assertThat(sm.apply(LogEntry.noop(6, 2))).as("a no-op has no reply").isNull();
            assertThat(sm.lastApplied()).isEqualTo(6);
            assertThat(contents(store)).containsExactlyEntriesOf(new TreeMap<>(java.util.Map.of("c", "3")));
        }
        try (LsmStore store = LsmStore.open(dir, Options.forTesting())) {
            assertThat(new KvStateMachine(store).lastApplied()).isEqualTo(6);
        }
    }

    @Test
    void entriesMustBeAppliedInOrder() throws IOException {
        try (LsmStore store = LsmStore.open(dir, Options.forTesting())) {
            KvStateMachine sm = new KvStateMachine(store);
            assertThatThrownBy(() -> sm.apply(entry(2, "SET", "a", "1"))).isInstanceOf(IllegalStateException.class);
            sm.apply(entry(1, "SET", "a", "1"));
            assertThatThrownBy(() -> sm.apply(entry(1, "SET", "a", "1"))).isInstanceOf(IllegalStateException.class);
            assertThat(sm.lastApplied()).isEqualTo(1);
        }
    }

    @Test
    void aCommandThatCannotRunRepliesWithAnErrorAndStillCountsAsApplied() throws IOException {
        Options options = Options.forTesting().toBuilder().maxValueSize(100).build();
        try (LsmStore store = LsmStore.open(dir, options)) {
            KvStateMachine sm = new KvStateMachine(store);
            assertThat(apply(sm, new LogEntry(1, 1, new byte[] {0, 0, 0, 9, 1}))).startsWith("-ERR");
            assertThat(apply(sm, entry(2, "GET", "a"))).startsWith("-ERR");
            assertThat(apply(sm, entry(3, "SET", "a"))).isEqualTo("-ERR wrong number of arguments for 'set' command\r\n");
            assertThat(apply(sm, entry(4, "SET", "\0x", "1"))).startsWith("-ERR").contains("reserved");
            assertThat(apply(sm, entry(5, "MSET", "a", "1", "b", "x".repeat(101)))).as("the store refuses the value")
                    .startsWith("-ERR");
            assertThat(sm.lastApplied()).isEqualTo(5);
            assertThat(contents(store)).as("nothing of a failed command is written").isEmpty();
        }
    }

    @Test
    void eachEntryIsOneAtomicBatchHoldingTheAppliedIndex() throws IOException {
        try (LsmStore store = LsmStore.open(dir, Options.forTesting())) {
            KvStateMachine sm = new KvStateMachine(store);
            long before = store.stats().writeBatches();
            sm.apply(entry(1, "MSET", "a", "1", "b", "2"));
            sm.apply(entry(2, "SET", "a", "1", "NX"));
            sm.apply(LogEntry.noop(3, 1));
            sm.apply(entry(4, "DEL", "nope"));
            assertThat(store.stats().writeBatches() - before).isEqualTo(4);
            assertThat(store.get(KvStateMachine.APPLIED_KEY)).hasSize(8);
        }
    }

    @Test
    void repliesAndContentsMatchSingleNodeMode() throws IOException {
        SplittableRandom random = new SplittableRandom(7);
        try (LsmStore single = LsmStore.open(dir.resolve("single"), Options.forTesting());
             LsmStore replicated = LsmStore.open(dir.resolve("replicated"), Options.forTesting())) {
            CommandHandler handler = new CommandHandler(single, new ServerStats(), ServerConfig.Fsync.EVERYSEC, 0, 1 << 20);
            RespWriter out = new RespWriter();
            KvStateMachine sm = new KvStateMachine(replicated);
            for (int i = 1; i <= 3_000; i++) {
                byte[][] command = randomWrite(random);
                handler.execute(command, out);
                ByteBuffer pending = out.outgoing();
                byte[] expected = new byte[pending.remaining()];
                pending.get(expected);
                out.consumed(expected.length);
                assertThat(text(sm.apply(new LogEntry(i, 1, CommandCodec.encode(command)))))
                        .as("command %d", i).isEqualTo(text(expected));
            }
            assertThat(contents(replicated)).isEqualTo(contents(single));
        }
    }

    private static byte[][] randomWrite(SplittableRandom random) {
        List<String> a = new ArrayList<>();
        switch (random.nextInt(4)) {
            case 0 -> {
                a.addAll(List.of("SET", key(random), "v" + random.nextInt(1000)));
                switch (random.nextInt(4)) {
                    case 0 -> a.add("NX");
                    case 1 -> a.add("xx");
                    default -> { }
                }
            }
            case 1 -> {
                a.add("DEL");
                for (int n = 1 + random.nextInt(4); n > 0; n--) {
                    a.add(key(random));
                }
            }
            case 2 -> {
                a.add("MSET");
                for (int n = 1 + random.nextInt(3); n > 0; n--) {
                    a.addAll(List.of(key(random), "m" + random.nextInt(1000)));
                }
            }
            default -> a.addAll(List.of("SET", key(random), "w" + random.nextInt(1000), "NX", "XX"));
        }
        return args(a.toArray(String[]::new));
    }

    private static String key(SplittableRandom random) {
        return "k" + random.nextInt(40);
    }

    /**
     * The store runs without syncing its write-ahead log, as in cluster mode, so a power loss loses
     * recent writes. The applied index lives in the same batches as the data, so after every loss the
     * store holds exactly the effect of entries 1..lastApplied: the node re-applies the rest from its
     * Raft log.
     */
    @Test
    void afterAPowerLossTheAppliedIndexMatchesTheDataExactly() throws IOException {
        long seed = new SplittableRandom().nextLong();
        SplittableRandom random = new SplittableRandom(seed);
        List<byte[][]> log = new ArrayList<>();
        for (int i = 0; i < 6_000; i++) {
            byte[][] command = randomWrite(random);
            if (command.length == 5) {
                command = args("SET", "k" + i % 40, "x" + i);
            }
            log.add(command);
        }
        FaultInjectionEnv env = new FaultInjectionEnv(true);
        Options options = Options.forTesting().toBuilder().syncPolicy(SyncPolicy.NONE).env(env).build();
        long highest = 0;
        int lostSome = 0;
        for (int round = 0; round < 25; round++) {
            LsmStore store = LsmStore.open(dir, options);
            KvStateMachine sm = new KvStateMachine(store);
            long applied = sm.lastApplied();
            if (applied < highest) {
                lostSome++;
            }
            assertThat(contents(store)).as("seed %d, round %d, applied %d", seed, round, applied)
                    .isEqualTo(model(log, applied));
            long upTo = Math.min(log.size(), applied + 1 + random.nextInt(400));
            for (long i = applied + 1; i <= upTo; i++) {
                sm.apply(new LogEntry(i, 1, CommandCodec.encode(log.get((int) i - 1))));
            }
            highest = Math.max(highest, upTo);
            env.simulatePowerLoss(random);
            abandon(store);
        }
        assertThat(lostSome).as("seed %d: power losses that lost applied entries", seed).isPositive();
    }

    /** Closes a store whose power was cut; its handles are dead, so closing may fail. */
    private static void abandon(LsmStore store) {
        try {
            store.close();
        } catch (IOException expected) {
            // Nothing it does now reaches the disk.
        }
    }

    /** What applying the first {@code n} commands leaves, by a separate simple model. */
    private static TreeMap<String, String> model(List<byte[][]> log, long n) {
        TreeMap<String, String> m = new TreeMap<>();
        for (int i = 0; i < n; i++) {
            String[] c = new String[log.get(i).length];
            for (int j = 0; j < c.length; j++) {
                c[j] = new String(log.get(i)[j], ISO_8859_1);
            }
            switch (c[0].toUpperCase(java.util.Locale.ROOT)) {
                case "SET" -> {
                    boolean nx = c.length > 3 && c[3].equalsIgnoreCase("NX");
                    boolean xx = c.length > 3 && c[3].equalsIgnoreCase("XX");
                    if ((!nx || !m.containsKey(c[1])) && (!xx || m.containsKey(c[1]))) {
                        m.put(c[1], c[2]);
                    }
                }
                case "DEL" -> {
                    for (int j = 1; j < c.length; j++) {
                        m.remove(c[j]);
                    }
                }
                case "MSET" -> {
                    for (int j = 1; j < c.length; j += 2) {
                        m.put(c[j], c[j + 1]);
                    }
                }
                default -> throw new AssertionError(c[0]);
            }
        }
        return m;
    }
}
