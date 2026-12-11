package io.github.surya_8143.lsmkv.util;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

class ByteArrayBuilderTest {

    @Test
    void appendsEveryKindOfFieldInOrder() throws CorruptionException {
        ByteArrayBuilder b = new ByteArrayBuilder(1);
        b.appendU8(0xAB).appendU32(0x01020304).appendU64(-1L).appendVarInt(300).appendVarLong(1L << 40)
                .append(utf8("xyz")).append(utf8("--ab--"), 2, 2);

        ByteBuffer in = ByteBuffer.wrap(b.toByteArray());
        assertThat(in.get() & 0xFF).isEqualTo(0xAB);
        assertThat(in.getInt()).isEqualTo(0x01020304);
        assertThat(in.getLong()).isEqualTo(-1L);
        assertThat(VarInt.readInt(in)).isEqualTo(300);
        assertThat(VarInt.readLong(in)).isEqualTo(1L << 40);
        byte[] rest = new byte[in.remaining()];
        in.get(rest);
        assertThat(Bytes.string(rest)).isEqualTo("xyzab");
        assertThat(b.size()).isEqualTo(1 + 4 + 8 + 2 + 6 + 5);
    }

    @Test
    void growsWellPastItsInitialCapacity() {
        ByteArrayBuilder b = new ByteArrayBuilder(2);
        for (int i = 0; i < 10_000; i++) {
            b.appendU8(i);
        }
        byte[] out = b.toByteArray();
        assertThat(out).hasSize(10_000);
        assertThat(out[9_999]).isEqualTo((byte) 9_999);
    }

    @Test
    void resetEmptiesAndChecksumCoversTheContents() {
        ByteArrayBuilder b = new ByteArrayBuilder(16).append(utf8("123456789"));
        assertThat(b.crc32c()).isEqualTo(0xE306_9283);
        b.reset();
        assertThat(b.size()).isZero();
        assertThat(b.toByteArray()).isEmpty();
    }
}
