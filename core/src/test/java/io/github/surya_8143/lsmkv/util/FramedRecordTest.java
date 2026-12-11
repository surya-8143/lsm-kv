package io.github.surya_8143.lsmkv.util;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.util.Arrays;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

class FramedRecordTest {

    @Test
    void layoutIsChecksumThenLengthThenPayload() {
        byte[] frame = FramedRecord.encode(utf8("abc"));
        assertThat(frame).hasSize(FramedRecord.HEADER_BYTES + 3);
        assertThat(Coding.getU32(frame, 4)).isEqualTo(3);
        assertThat(Arrays.copyOfRange(frame, 8, 11)).isEqualTo(utf8("abc"));
        // The checksum covers the length bytes and the payload: frame[4..end).
        assertThat(Coding.getU32(frame, 0)).isEqualTo(Crc.crc32c(frame, 4, frame.length - 4));
    }

    @Test
    void roundTripsEmptySmallAndLargePayloads() throws CorruptionException {
        for (byte[] payload : new byte[][] {Bytes.EMPTY, utf8("x"), new byte[100_000]}) {
            assertThat(FramedRecord.decode(FramedRecord.encode(payload))).isEqualTo(payload);
        }
    }

    @Test
    void detectsEverySingleBitFlip() {
        byte[] payload = new byte[40];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 7);
        }
        byte[] frame = FramedRecord.encode(payload);
        for (int bit = 0; bit < frame.length * 8; bit++) {
            byte[] flipped = frame.clone();
            flipped[bit / 8] ^= (byte) (1 << (bit % 8));
            assertThatThrownBy(() -> FramedRecord.decode(flipped))
                    .as("bit %d flipped", bit)
                    .isInstanceOf(CorruptionException.class);
        }
    }

    @Test
    void rejectsTrailingGarbageAndTruncation() {
        byte[] frame = FramedRecord.encode(utf8("payload"));
        assertThatThrownBy(() -> FramedRecord.decode(Arrays.copyOf(frame, frame.length + 1)))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("trailing");
        for (int len = 0; len < frame.length; len++) {
            byte[] cut = Arrays.copyOf(frame, len);
            assertThatThrownBy(() -> FramedRecord.decode(cut)).as("cut to %d bytes", len)
                    .isInstanceOf(CorruptionException.class);
        }
    }

    @Test
    void rejectsPayloadsOverTheLimit() {
        assertThatThrownBy(() -> FramedRecord.encode(new byte[FramedRecord.MAX_PAYLOAD_BYTES + 1]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void findsAValidFrameInsideABuffer() {
        byte[] frame = FramedRecord.encode(utf8("hello"));
        byte[] buf = new byte[3 + frame.length + 2];
        System.arraycopy(frame, 0, buf, 3, frame.length);
        assertThat(FramedRecord.isValidAt(buf, 3, buf.length)).isTrue();
        assertThat(FramedRecord.isValidAt(buf, 2, buf.length)).isFalse();
        assertThat(FramedRecord.isValidAt(buf, 3, 3 + frame.length - 1)).as("frame cut by the limit").isFalse();
        assertThat(FramedRecord.isValidAt(new byte[64], 0, 64)).as("zeros").isFalse();
    }

    @Property
    void anyPayloadRoundTrips(@ForAll @Size(max = 300) byte[] payload) throws CorruptionException {
        assertThat(FramedRecord.decode(FramedRecord.encode(payload))).isEqualTo(payload);
    }
}
