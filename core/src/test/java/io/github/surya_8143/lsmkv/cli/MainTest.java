package io.github.surya_8143.lsmkv.cli;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.sstable.TableBuilder;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MainTest {

    @TempDir
    Path dir;

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    @Test
    void dumpSstPrintsTheFooterIndexEntriesAndStats() throws IOException {
        Path table = dir.resolve("000007.sst");
        TableBuilder builder = TableBuilder.create(NioEnv.INSTANCE, table, 7, Options.forTesting());
        builder.add(utf8("alpha"), Value.put(utf8("one")));
        builder.add(utf8("beta"), Value.TOMBSTONE);
        builder.add(new byte[] {(byte) 0xFF}, Value.put(new byte[200]));
        builder.finish();

        assertThat(run("dump-sst", table.toString())).isZero();
        String text = stdout();
        assertThat(text).contains("Table 000007.sst")
                .contains("entries 3")
                .contains("\"alpha\" = \"one\"")
                .contains("\"beta\" = TOMBSTONE")
                .contains("0xff = 0x00000000")
                .contains("(200 bytes)")
                .contains("1 tombstone");
    }

    @Test
    void dumpManifestPrintsLevelsAndFiles() throws IOException {
        try (LsmStore store = LsmStore.open(dir, Options.forTesting())) {
            store.put(utf8("a"), utf8("1"));
            store.put(utf8("z"), utf8("2"));
        }
        assertThat(run("dump-manifest", dir.toString())).isZero();
        assertThat(stdout()).contains("format 1").contains("L0: 1 file").contains("[\"a\" .. \"z\"]");
    }

    @Test
    void statsPrintsLevelsSizesKeyRangesAndSpaceAmplification() throws IOException {
        fillWithTwoCopiesOfEveryKey();

        assertThat(run("stats", dir.toString())).isZero();
        String text = stdout();
        assertThat(text).contains("L0")
                .contains("2 files")
                .contains("\"key000\" .. \"key099\"")
                .contains("Live data (merge of every table): 100 keys")
                .contains("Space amplification: ");
        String amp = text.substring(text.indexOf("Space amplification: ") + "Space amplification: ".length()).trim();
        assertThat(Double.parseDouble(amp.substring(0, amp.indexOf(' ')))).as("two copies, plus block, index and filter overhead").isBetween(1.8, 2.8);
    }

    @Test
    void statsLeavesTheStoreUntouched() throws IOException {
        fillWithTwoCopiesOfEveryKey();
        String before = listing();
        assertThat(run("stats", dir.toString())).isZero();
        assertThat(listing()).isEqualTo(before);
    }

    private void fillWithTwoCopiesOfEveryKey() throws IOException {
        // One flush per round (the 4 KiB test memtable would rotate several times), no compaction.
        Options options = Options.forTesting().toBuilder().memtableSize(64 * 1024)
                .l0CompactionTrigger(1_000).l0SlowdownTrigger(1_000).l0StopTrigger(1_000).build();
        try (LsmStore store = LsmStore.open(dir, options)) {
            for (int round = 0; round < 2; round++) {
                for (int i = 0; i < 100; i++) {
                    store.put(utf8("key%03d".formatted(i)), utf8(("round" + round).repeat(10)));
                }
                store.flushForTesting();
            }
        }
    }

    /** Every file with its size and modification time. */
    private String listing() throws IOException {
        StringBuilder sb = new StringBuilder();
        try (var files = Files.list(dir)) {
            for (Path p : files.sorted().toList()) {
                sb.append(p.getFileName()).append(' ').append(Files.size(p)).append(' ')
                        .append(Files.getLastModifiedTime(p)).append('\n');
            }
        }
        return sb.toString();
    }

    @Test
    void reportsUsageAndErrors() {
        assertThat(run()).isEqualTo(2);
        assertThat(stderr()).contains("usage");
        assertThat(run("no-such-command")).isEqualTo(2);
        assertThat(run("dump-sst", dir.resolve("missing.sst").toString())).isEqualTo(1);
        assertThat(stderr()).contains("error");
        assertThat(run("dump-manifest", dir.toString())).as("no MANIFEST yet").isEqualTo(1);
    }

    @Test
    void nodeRefusesBadArgumentsBeforeTouchingTheDisk() {
        String peers = "1=127.0.0.1:7001/6381,2=127.0.0.1:7002/6382";
        String nodeDir = dir.resolve("n1").toString();
        assertNodeUsage("needs --id and --peers", "node");
        assertNodeUsage("needs --id and --peers", "node", "--id", "1");
        assertNodeUsage("missing a value after --peers", "node", "--id", "1", "--peers");
        assertNodeUsage("--id needs a number", "node", "--id", "one", "--peers", peers);
        assertNodeUsage("not in the member list", "node", "--id", "3", "--peers", peers);
        assertNodeUsage("listed twice", "node", "--id", "1", "--peers", peers + ",1=127.0.0.1:7009/6389");
        assertNodeUsage("look like", "node", "--id", "1", "--peers", "1=127.0.0.1:7001");
        assertNodeUsage("--port doesn't apply", "node", "--id", "1", "--peers", peers, "--port", "6380");
        assertNodeUsage("--fsync doesn't apply", "node", "--id", "1", "--peers", peers, "--fsync", "always");
        assertNodeUsage("--tick-ms needs", "node", "--id", "1", "--peers", peers, "--tick-ms", "0");
        assertNodeUsage("--tick-ms needs", "node", "--id", "1", "--peers", peers, "--tick-ms", "fast");
        assertNodeUsage("--bogus", "node", "--id", "1", "--peers", peers, "--dir", nodeDir, "--bogus", "x");
        assertThat(dir.resolve("n1")).doesNotExist();
    }

    @Test
    void nodeReportsAPortThatIsTaken() throws IOException {
        try (ServerSocket taken = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            String peers = "1=127.0.0.1:" + taken.getLocalPort() + "/" + taken.getLocalPort();
            assertThat(run("node", "--id", "1", "--peers", peers, "--dir", dir.resolve("n1").toString()))
                    .isEqualTo(1);
            assertThat(stderr()).contains("error");
        }
    }

    private void assertNodeUsage(String message, String... args) {
        err.reset();
        assertThat(run(args)).as(String.join(" ", args)).isEqualTo(2);
        assertThat(stderr()).contains(message).contains("usage");
    }

    private int run(String... args) {
        return Main.run(args, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
    }

    private String stdout() {
        return out.toString(StandardCharsets.UTF_8);
    }

    private String stderr() {
        return err.toString(StandardCharsets.UTF_8);
    }
}
