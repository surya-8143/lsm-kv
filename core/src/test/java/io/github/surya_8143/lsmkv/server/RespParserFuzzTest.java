package io.github.surya_8143.lsmkv.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

/**
 * Random commands, encoded the way clients do, delivered in random chunks (as TCP may), must parse
 * back to exactly the commands sent, in order.
 */
class RespParserFuzzTest {

    @Property(tries = 300)
    void anyChunkingOfAnyCommandsParsesBackToThem(@ForAll("commands") List<List<byte[]>> commands,
                                                  @ForAll("chunkSizes") List<Integer> chunkSizes) throws Exception {
        byte[] wire = encode(commands);
        RespParser parser = new RespParser(4096);
        ByteBuffer buffer = ByteBuffer.allocate(RespParser.MAX_INLINE + 1024);
        List<byte[][]> parsed = new ArrayList<>();
        int at = 0;
        for (int i = 0; at < wire.length; i++) {
            int n = Math.min(Math.min(chunkSizes.get(i % chunkSizes.size()), buffer.remaining()), wire.length - at);
            buffer.put(wire, at, n);
            at += n;
            buffer.flip();
            parser.parse(buffer, parsed);
            buffer.compact();
        }

        assertThat(parsed).hasSize(commands.size());
        for (int c = 0; c < commands.size(); c++) {
            assertThat(parsed.get(c)).as("command %d", c).isDeepEqualTo(commands.get(c).toArray(new byte[0][]));
        }
        assertThat(buffer.position()).as("nothing left over").isZero();
    }

    @Provide
    Arbitrary<List<List<byte[]>>> commands() {
        Arbitrary<byte[]> arg = Arbitraries.oneOf(
                Arbitraries.bytes().array(byte[].class).ofMaxSize(40),
                Arbitraries.bytes().array(byte[].class).ofMinSize(1000).ofMaxSize(4096),
                Arbitraries.of("GET", "SET", "\r\n", "$-1", "*2", "").map(s -> s.getBytes(StandardCharsets.US_ASCII)));
        return arg.list().ofMinSize(1).ofMaxSize(8).list().ofMaxSize(20);
    }

    @Provide
    Arbitrary<List<Integer>> chunkSizes() {
        return Arbitraries.integers().between(1, 5000).list().ofMinSize(1).ofMaxSize(10);
    }

    private static byte[] encode(List<List<byte[]>> commands) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (List<byte[]> command : commands) {
            out.writeBytes(("*" + command.size() + "\r\n").getBytes(StandardCharsets.US_ASCII));
            for (byte[] arg : command) {
                out.writeBytes(("$" + arg.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
                out.writeBytes(arg);
                out.writeBytes(new byte[] {'\r', '\n'});
            }
        }
        return out.toByteArray();
    }
}
