package io.github.surya_8143.lsmkv.util;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.hash.Hashing;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class Murmur3Test {

    @Test
    void matchesGuavaOnTenThousandRandomInputs() {
        SplittableRandom random = new SplittableRandom(2026);
        for (int i = 0; i < 10_000; i++) {
            byte[] input = new byte[random.nextInt(101)];
            random.nextBytes(input);
            assertThat(Murmur3.hash128(input, 0)).as("input %s", Bytes.hex(input)).containsExactly(guava(input));
        }
    }

    @Test
    void coversEveryTailLength() {
        // Lengths 0-15 exercise each case of the tail switch; 16-47 add whole blocks before it.
        byte[] data = new byte[48];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i * 37 + 11);
        }
        for (int length = 0; length <= data.length; length++) {
            byte[] input = Arrays.copyOf(data, length);
            assertThat(Murmur3.hash128(input, 0)).as("length %d", length).containsExactly(guava(input));
        }
    }

    @Test
    void theEmptyInputWithSeedZeroHashesToZero() {
        assertThat(Murmur3.hash128(Bytes.EMPTY, 0)).containsExactly(0L, 0L);
    }

    @Test
    void differentSeedsGiveDifferentHashes() {
        assertThat(Murmur3.hash128(utf8("key"), 0)).isNotEqualTo(Murmur3.hash128(utf8("key"), 1));
    }

    /** Guava's asBytes() is h1 then h2, each little-endian. */
    private static long[] guava(byte[] input) {
        ByteBuffer bytes = ByteBuffer.wrap(Hashing.murmur3_128(0).hashBytes(input).asBytes()).order(ByteOrder.LITTLE_ENDIAN);
        return new long[] {bytes.getLong(), bytes.getLong()};
    }
}
