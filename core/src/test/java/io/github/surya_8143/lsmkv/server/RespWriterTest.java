package io.github.surya_8143.lsmkv.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class RespWriterTest {

    private final RespWriter out = new RespWriter();

    @Test
    void encodesEveryReplyType() {
        out.simpleString("OK");
        out.error("ERR unknown command 'x'");
        out.integer(-42);
        out.bulk(new byte[] {'h', 0, '\r', '\n'});
        out.nullBulk();
        out.arrayHeader(2);
        out.bulk("a".getBytes(StandardCharsets.US_ASCII));
        out.nullBulk();
        out.arrayHeader(0);

        assertThat(drain()).isEqualTo("+OK\r\n-ERR unknown command 'x'\r\n:-42\r\n$4\r\nh\0\r\n\r\n$-1\r\n"
                + "*2\r\n$1\r\na\r\n$-1\r\n*0\r\n");
    }

    @Test
    void simpleStringsAndErrorsCannotBreakTheFraming() {
        out.error("bad\r\nthing");
        out.simpleString("two\nlines");

        assertThat(drain()).isEqualTo("-bad  thing\r\n+two lines\r\n");
    }

    @Test
    void integersCoverTheWholeRange() {
        out.integer(0);
        out.integer(Long.MIN_VALUE);
        out.integer(Long.MAX_VALUE);

        assertThat(drain()).isEqualTo(":0\r\n:-9223372036854775808\r\n:9223372036854775807\r\n");
    }

    @Test
    void outputCanBeWrittenOutInPiecesWhileMoreIsAppended() {
        byte[] big = new byte[100_000];
        out.bulk(big);
        assertThat(out.pending()).isEqualTo(100_000 + "$100000\r\n".length() + 2);

        ByteBuffer first = out.outgoing();
        first.position(first.position() + 1000);
        out.consumed(1000);
        out.simpleString("OK");
        assertThat(out.pending()).isEqualTo(100_000 + 9 + 2 - 1000 + 5);

        ByteBuffer rest = out.outgoing();
        byte[] tail = new byte[rest.remaining()];
        rest.get(tail);
        out.consumed(tail.length);
        assertThat(new String(tail, tail.length - 7, 7, StandardCharsets.ISO_8859_1)).isEqualTo("\r\n+OK\r\n");
        assertThat(out.pending()).isZero();
    }

    private String drain() {
        ByteBuffer bytes = out.outgoing();
        byte[] copy = new byte[bytes.remaining()];
        bytes.get(copy);
        out.consumed(copy.length);
        return new String(copy, StandardCharsets.ISO_8859_1);
    }
}
