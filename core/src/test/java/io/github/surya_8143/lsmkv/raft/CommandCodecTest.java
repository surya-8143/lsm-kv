package io.github.surya_8143.lsmkv.raft;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.util.Arrays;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class CommandCodecTest {

    @Test
    void theFormatIsArgcThenLengthPrefixedArguments() {
        byte[] encoded = CommandCodec.encode(new byte[][] {utf8("SET"), utf8("k"), new byte[200]});
        byte[] expectedStart = {0, 0, 0, 3, 3, 'S', 'E', 'T', 1, 'k', (byte) 0xC8, 0x01};
        assertThat(Arrays.copyOf(encoded, expectedStart.length)).isEqualTo(expectedStart);
        assertThat(encoded).hasSize(expectedStart.length + 200);
    }

    @Test
    void randomCommandsRoundTrip() throws CorruptionException {
        SplittableRandom random = new SplittableRandom(42);
        for (int i = 0; i < 500; i++) {
            byte[][] args = new byte[1 + random.nextInt(6)][];
            for (int a = 0; a < args.length; a++) {
                args[a] = new byte[random.nextInt(10) == 0 ? random.nextInt(70_000) : random.nextInt(20)];
                random.nextBytes(args[a]);
            }
            assertThat(CommandCodec.decode(CommandCodec.encode(args))).isDeepEqualTo(args);
        }
    }

    @Test
    void aCommandNeedsAtLeastOneArgument() {
        assertThatThrownBy(() -> CommandCodec.encode(new byte[0][])).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void malformedBytesAreCorruption() {
        byte[] good = CommandCodec.encode(new byte[][] {utf8("DEL"), utf8("a"), utf8("b")});
        assertThatThrownBy(() -> CommandCodec.decode(new byte[0])).isInstanceOf(CorruptionException.class);
        assertThatThrownBy(() -> CommandCodec.decode(Arrays.copyOf(good, good.length - 1)))
                .as("truncated").isInstanceOf(CorruptionException.class);
        assertThatThrownBy(() -> CommandCodec.decode(Arrays.copyOf(good, good.length + 1)))
                .as("trailing bytes").isInstanceOf(CorruptionException.class);
        assertThatThrownBy(() -> CommandCodec.decode(new byte[] {0, 0, 0, 0}))
                .as("no arguments").isInstanceOf(CorruptionException.class);
        assertThatThrownBy(() -> CommandCodec.decode(new byte[] {(byte) 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 1, 'x'}))
                .as("an argument count the bytes can't hold, so nothing huge is allocated")
                .isInstanceOf(CorruptionException.class);
        assertThatThrownBy(() -> CommandCodec.decode(new byte[] {0, 0, 0, 1, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07}))
                .as("a length past the end").isInstanceOf(CorruptionException.class);
    }
}
