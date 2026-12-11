package io.github.surya_8143.lsmkv.bloom;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import java.util.List;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

class BloomFilterTest {

    @Property
    void neverReportsAnAddedKeyAsAbsent(@ForAll @Size(max = 300) List<@Size(min = 1, max = 12) byte[]> keys,
                                        @ForAll @IntRange(min = 1, max = 20) int bitsPerKey) throws CorruptionException {
        BloomFilterBuilder builder = new BloomFilterBuilder();
        keys.forEach(builder::add);
        BloomFilter filter = BloomFilter.decode(builder.build(bitsPerKey));
        for (byte[] key : keys) {
            assertThat(filter.mightContain(key)).isTrue();
        }
    }

    @Test
    void tenBitsPerKeyGivesAboutOnePercentFalsePositives() throws CorruptionException {
        // Theory: (1 - e^(-k n / m))^k with m/n = 10 and k = 7 gives 0.82%.
        assertThat(falsePositiveRate(10)).isBetween(0.005, 0.012);
    }

    @Test
    void fiveBitsPerKeyGivesAboutNinePercentFalsePositives() throws CorruptionException {
        // Theory: m/n = 5, k = 3 gives 9.2%.
        assertThat(falsePositiveRate(5)).isBetween(0.07, 0.115);
    }

    @Test
    void sizesTheBitArrayAndChoosesKFromBitsPerKey() throws CorruptionException {
        BloomFilterBuilder builder = new BloomFilterBuilder();
        for (int i = 0; i < 1_000; i++) {
            builder.add(utf8("k" + i));
        }
        BloomFilter ten = BloomFilter.decode(builder.build(10));
        assertThat(ten.numBits()).isEqualTo(10_048).as("10,000 rounded up to a multiple of 64");
        assertThat(ten.hashCount()).isEqualTo(7);
        assertThat(BloomFilter.decode(builder.build(1)).hashCount()).isEqualTo(1);
        assertThat(BloomFilter.decode(builder.build(60)).hashCount()).isEqualTo(30).as("k is capped at 30");

        BloomFilter empty = BloomFilter.decode(new BloomFilterBuilder().build(10));
        assertThat(empty.numBits()).isEqualTo(64).as("at least one word");
        assertThat(empty.mightContain(utf8("anything"))).isFalse();
    }

    @Test
    void theEncodingIsChecksummed() {
        BloomFilterBuilder builder = new BloomFilterBuilder();
        builder.add(utf8("a"));
        byte[] encoded = builder.build(10);
        for (int i = 0; i < encoded.length; i++) {
            byte[] damaged = encoded.clone();
            damaged[i] ^= 4;
            assertThatThrownBy(() -> BloomFilter.decode(damaged)).as("flip at %d", i)
                    .isInstanceOf(CorruptionException.class);
        }
    }

    /** Builds a filter over 100,000 keys and probes it with 100,000 keys that were never added. */
    private static double falsePositiveRate(int bitsPerKey) throws CorruptionException {
        BloomFilterBuilder builder = new BloomFilterBuilder();
        for (int i = 0; i < 100_000; i++) {
            builder.add(utf8("present-" + i));
        }
        BloomFilter filter = BloomFilter.decode(builder.build(bitsPerKey));
        int falsePositives = 0;
        for (int i = 0; i < 100_000; i++) {
            if (filter.mightContain(utf8("absent-" + i))) {
                falsePositives++;
            }
        }
        double rate = falsePositives / 100_000.0;
        System.out.printf("BloomFilterTest: %d bits/key, k = %d -> false-positive rate %.3f%%%n",
                bitsPerKey, filter.hashCount(), rate * 100);
        return rate;
    }
}
