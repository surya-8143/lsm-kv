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
import java.nio.charset.StandardCharsets;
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
    void reportsUsageAndErrors() {
        assertThat(run()).isEqualTo(2);
        assertThat(stderr()).contains("usage");
        assertThat(run("no-such-command")).isEqualTo(2);
        assertThat(run("dump-sst", dir.resolve("missing.sst").toString())).isEqualTo(1);
        assertThat(stderr()).contains("error");
        assertThat(run("dump-manifest", dir.toString())).as("no MANIFEST yet").isEqualTo(1);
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
