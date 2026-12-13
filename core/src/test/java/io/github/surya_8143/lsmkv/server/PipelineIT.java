package io.github.surya_8143.lsmkv.server;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Pipelining: a client sends many commands without waiting, here 10,000 in one write, and must get
 * every reply, in order. The server reads them in buffer-sized pieces over many loop rounds.
 */
class PipelineIT {

    private static final int COMMANDS = 10_000;

    @TempDir
    Path dir;

    @ParameterizedTest
    @EnumSource(ServerConfig.Fsync.class)
    void tenThousandPipelinedCommandsGetTheirRepliesInOrder(ServerConfig.Fsync fsync) throws Exception {
        EventLoopServer server = EventLoopServer.start(ServerConfig.defaults(dir).withPort(0).withFsync(fsync));
        try (RawClient raw = new RawClient(server.port())) {
            ByteArrayOutputStream sets = new ByteArrayOutputStream();
            for (int i = 0; i < COMMANDS; i++) {
                sets.writeBytes(RawClient.command("SET", key(i), value(i)));
            }
            raw.send(sets.toByteArray());
            for (int i = 0; i < COMMANDS; i++) {
                assertThat(raw.readReply()).as("reply %d", i).isEqualTo("OK");
            }

            // Interleaved reads and writes: each reply must reflect every command before it.
            ByteArrayOutputStream mixed = new ByteArrayOutputStream();
            for (int i = 0; i < COMMANDS; i++) {
                mixed.writeBytes(i % 3 == 0 ? RawClient.command("DEL", key(i)) : RawClient.command("GET", key(i)));
                mixed.writeBytes(RawClient.command("EXISTS", key(i)));
            }
            raw.send(mixed.toByteArray());
            for (int i = 0; i < COMMANDS; i++) {
                if (i % 3 == 0) {
                    assertThat(raw.readReply()).as("DEL %d", i).isEqualTo(1L);
                    assertThat(raw.readReply()).as("EXISTS %d after DEL", i).isEqualTo(0L);
                } else {
                    assertThat(new String((byte[]) raw.readReply(), ISO_8859_1)).as("GET %d", i).isEqualTo(value(i));
                    assertThat(raw.readReply()).as("EXISTS %d", i).isEqualTo(1L);
                }
            }
        } finally {
            server.stop();
        }
        assertThat(server.failure()).isNull();
        assertThat(server.stats().commandsProcessed()).isEqualTo(3L * COMMANDS);
        if (fsync == ServerConfig.Fsync.ALWAYS) {
            // Group commit: one fsync per loop round with writes, not one per write.
            long syncs = server.stats().walSyncRounds();
            assertThat(syncs).isPositive().isLessThan(COMMANDS / 10);
            int deletes = (COMMANDS + 2) / 3;
            System.out.printf("PipelineIT (fsync=always): %,d pipelined writes acknowledged after %,d fsyncs%n",
                    COMMANDS + deletes, syncs);
        } else {
            assertThat(server.stats().walSyncRounds()).isZero();
        }
    }

    private static String key(int i) {
        return "key%05d".formatted(i);
    }

    private static String value(int i) {
        return "value-" + i + "-" + "x".repeat(i % 50);
    }
}
