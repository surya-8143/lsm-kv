package io.github.surya_8143.lsmkv.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RespParserTest {

    private static final int MAX_BULK = 1024;

    private final RespParser parser = new RespParser(MAX_BULK);
    private final ByteBuffer buffer = ByteBuffer.allocate(RespParser.MAX_INLINE + 1024);

    @Test
    void parsesAnArrayOfBulkStrings() throws Exception {
        assertThat(feed("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n")).containsExactly(List.of("SET", "k", "hello"));
    }

    @Test
    void parsesManyCommandsFromOneBuffer() throws Exception {
        String one = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
        assertThat(feed(one.repeat(500) + "PING\r\n")).hasSize(501).last().isEqualTo(List.of("PING"));
    }

    @Test
    void bulkStringsAreBinarySafe() throws Exception {
        byte[] value = new byte[256];
        for (int i = 0; i < value.length; i++) {
            value[i] = (byte) i;
        }
        List<byte[][]> commands = feedBytes(concat(ascii("*2\r\n$4\r\nECHO\r\n$256\r\n"), value, ascii("\r\n")));
        assertThat(commands).hasSize(1);
        assertThat(commands.get(0)[1]).isEqualTo(value);
    }

    @Test
    void aCommandSplitAtEveryByteBoundaryParsesTheSame() throws Exception {
        byte[] input = ascii("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$10\r\n0123\r\n6789\r\nPING hello\r\n*1\r\n$4\r\nQUIT\r\n");
        List<List<String>> expected = List.of(List.of("SET", "key", "0123\r\n6789"), List.of("PING", "hello"), List.of("QUIT"));
        for (int split = 0; split <= input.length; split++) {
            RespParser fresh = new RespParser(MAX_BULK);
            ByteBuffer buf = ByteBuffer.allocate(4096);
            List<byte[][]> out = new ArrayList<>();
            feedInto(fresh, buf, Arrays.copyOfRange(input, 0, split), out);
            feedInto(fresh, buf, Arrays.copyOfRange(input, split, input.length), out);
            assertThat(strings(out)).as("split at %d", split).isEqualTo(expected);
        }
        RespParser byteByByte = new RespParser(MAX_BULK);
        ByteBuffer buf = ByteBuffer.allocate(4096);
        List<byte[][]> out = new ArrayList<>();
        for (byte b : input) {
            feedInto(byteByByte, buf, new byte[] {b}, out);
        }
        assertThat(strings(out)).as("one byte at a time").isEqualTo(expected);
    }

    @Test
    void aBigValueNeverHasToFitInTheReadBuffer() throws Exception {
        RespParser big = new RespParser(1 << 20);
        ByteBuffer small = ByteBuffer.allocate(RespParser.MAX_INLINE + 16);
        byte[] value = new byte[1 << 20];
        Arrays.fill(value, (byte) 'v');
        byte[] input = concat(ascii("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048576\r\n"), value, ascii("\r\n"));
        List<byte[][]> out = new ArrayList<>();
        for (int at = 0; at < input.length; at += 7_000) {
            feedInto(big, small, Arrays.copyOfRange(input, at, Math.min(input.length, at + 7_000)), out);
        }
        assertThat(out).hasSize(1);
        assertThat(out.get(0)[2]).isEqualTo(value);
    }

    @Test
    void aCommandWithMoreArgumentsThanArePreallocatedParsesWhole() throws Exception {
        int keys = RespParser.PREALLOCATED_ARGS * 3 + 7;
        StringBuilder wire = new StringBuilder("*" + (keys + 1) + "\r\n$4\r\nMGET\r\n");
        List<String> expected = new ArrayList<>(List.of("MGET"));
        for (int i = 0; i < keys; i++) {
            String key = "k" + i;
            wire.append('$').append(key.length()).append("\r\n").append(key).append("\r\n");
            expected.add(key);
        }
        List<byte[][]> out = feedBytes(ascii(wire.toString()));
        assertThat(out).hasSize(1);
        assertThat(out.get(0).length).isEqualTo(keys + 1);
        assertThat(strings(out).get(0)).isEqualTo(expected);
    }

    @Test
    void headersAloneDoNotMakeTheParserAllocateWhatTheyDeclare() throws Exception {
        // Allocating what the headers declare would take 1,000 x (1 GiB + 1M slots): far past any heap.
        List<RespParser> parsers = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            RespParser liar = new RespParser(Integer.MAX_VALUE - 16);
            List<byte[][]> out = new ArrayList<>();
            feedInto(liar, ByteBuffer.allocate(64), ascii("*1048576\r\n$1073741824\r\nabc"), out);
            assertThat(out).isEmpty();
            parsers.add(liar);
        }
        assertThat(parsers).hasSize(1_000);
    }

    @Test
    void parsesInlineCommandsWithQuotes() throws Exception {
        assertThat(feed("set k \"hello world\"\r\nGET  k\n  PING  \r\n"))
                .containsExactly(List.of("set", "k", "hello world"), List.of("GET", "k"), List.of("PING"));
        // Redis's rules (sdssplitargs): \n \r \t \b \a \\ \" and \xHH inside double quotes; only \'
        // inside single quotes.
        assertThat(feed("ECHO \"a\\tb\\x41\\\"\\\\\" 'it\\'s' \"\"\r\n"))
                .containsExactly(List.of("ECHO", "a\tbA\"\\", "it's", ""));
    }

    @Test
    void emptyArraysAndBlankLinesAreIgnored() throws Exception {
        assertThat(feed("*0\r\n\r\n*-1\r\n   \r\nPING\r\n")).containsExactly(List.of("PING"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
        "*abc\\r\\n                 | invalid multibulk length",
        "*1048577\\r\\n             | invalid multibulk length",
        "*1\\r\\n+PING\\r\\n          | expected '$', got '+'",
        "*1\\r\\n$-1\\r\\n            | invalid bulk length",
        "*1\\r\\n$1025\\r\\n          | invalid bulk length",
        "*1\\r\\n$x\\r\\n             | invalid bulk length",
        "*1\\r\\n$4\\r\\nPINGxx       | expected CRLF after a bulk string",
        "ECHO \"abc\\r\\n             | unbalanced quotes in request",
        "ECHO \"a\"b\\r\\n            | unbalanced quotes in request",
    })
    void malformedInputIsAProtocolError(String input, String message) {
        assertThatThrownBy(() -> feed(input.strip().replace("\\r", "\r").replace("\\n", "\n")))
                .isInstanceOf(RespParser.ProtocolError.class).hasMessage(message);
    }

    @Test
    void anOverlongLineIsAProtocolErrorBeforeItsEndArrives() {
        assertThatThrownBy(() -> feed("x".repeat(RespParser.MAX_INLINE + 1)))
                .isInstanceOf(RespParser.ProtocolError.class).hasMessage("too big inline request");
        assertThatThrownBy(() -> feed("*" + "1".repeat(RespParser.MAX_INLINE + 1)))
                .isInstanceOf(RespParser.ProtocolError.class).hasMessage("too big multibulk count string");
    }

    @Test
    void anIncompleteCommandProducesNothingYet() throws Exception {
        assertThat(feed("*2\r\n$3\r\nGET\r\n$1\r\n")).isEmpty();
        assertThat(feed("k\r\n")).containsExactly(List.of("GET", "k"));
    }

    private List<List<String>> feed(String input) throws RespParser.ProtocolError {
        return strings(feedBytes(ascii(input)));
    }

    private List<byte[][]> feedBytes(byte[] input) throws RespParser.ProtocolError {
        List<byte[][]> out = new ArrayList<>();
        feedInto(parser, buffer, input, out);
        return out;
    }

    /** What a connection does: append what arrived, parse, keep the unparsed rest. */
    private static void feedInto(RespParser parser, ByteBuffer buf, byte[] chunk, List<byte[][]> out)
            throws RespParser.ProtocolError {
        int at = 0;
        while (at < chunk.length) {
            int n = Math.min(buf.remaining(), chunk.length - at);
            buf.put(chunk, at, n);
            at += n;
            buf.flip();
            parser.parse(buf, out);
            buf.compact();
        }
        if (chunk.length == 0) {
            buf.flip();
            parser.parse(buf, out);
            buf.compact();
        }
    }

    private static List<List<String>> strings(List<byte[][]> commands) {
        List<List<String>> result = new ArrayList<>();
        for (byte[][] command : commands) {
            List<String> args = new ArrayList<>();
            for (byte[] arg : command) {
                args.add(new String(arg, StandardCharsets.ISO_8859_1));
            }
            result.add(args);
        }
        return result;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    private static byte[] concat(byte[]... parts) {
        int length = 0;
        for (byte[] p : parts) {
            length += p.length;
        }
        byte[] all = new byte[length];
        int at = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, all, at, p.length);
            at += p.length;
        }
        return all;
    }
}
