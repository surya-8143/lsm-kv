package io.github.surya_8143.lsmkv.sstable;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BlockTest {

    @Test
    void aSingleEntry() throws IOException {
        Block block = build(16, Map.of("k", Value.put(utf8("v"))));
        BlockIterator it = block.iterator();
        it.seekToFirst();
        assertThat(Bytes.string(it.key())).isEqualTo("k");
        assertThat(it.value()).isEqualTo(Value.put(utf8("v")));
        it.next();
        assertThat(it.isValid()).isFalse();

        it.seek(utf8("a"));
        assertThat(Bytes.string(it.key())).isEqualTo("k");
        it.seek(utf8("k"));
        assertThat(Bytes.string(it.key())).isEqualTo("k");
        it.seek(utf8("l"));
        assertThat(it.isValid()).isFalse();
    }

    @Test
    void anEmptyBlockHasNoEntries() throws IOException {
        BlockBuilder builder = new BlockBuilder(16);
        assertThat(builder.isEmpty()).isTrue();
        BlockIterator it = new Block(builder.finish()).iterator();
        it.seekToFirst();
        assertThat(it.isValid()).isFalse();
        it.seek(utf8("x"));
        assertThat(it.isValid()).isFalse();
    }

    @ParameterizedTest(name = "restart interval {0}")
    @ValueSource(ints = {1, 2, 16})
    void manyEntriesIterateAndSeekCorrectly(int restartInterval) throws IOException {
        TreeMap<String, Value> entries = new TreeMap<>();
        for (int i = 0; i < 500; i += 2) {
            entries.put("key%05d".formatted(i), i % 10 == 0 ? Value.TOMBSTONE : Value.put(utf8("value-" + i)));
        }
        Block block = build(restartInterval, entries);
        assertThat(drain(block)).containsExactlyElementsOf(describe(entries));

        BlockIterator it = block.iterator();
        for (int i = 0; i <= 500; i++) {
            // Even i hits a key exactly; odd i falls between two keys.
            String target = "key%05d".formatted(i);
            it.seek(utf8(target));
            String expected = entries.ceilingKey(target);
            assertThat(it.isValid() ? Bytes.string(it.key()) : null).as("seek %s", target).isEqualTo(expected);
        }
        it.seek(utf8("a"));
        assertThat(Bytes.string(it.key())).as("before the first key").isEqualTo("key00000");
        it.seek(utf8("key00002\0"));
        assertThat(Bytes.string(it.key())).as("just after a key").isEqualTo("key00004");
        it.seek(utf8("z"));
        assertThat(it.isValid()).as("after the last key").isFalse();
    }

    @Test
    void sharedPrefixesAreStoredOnce() throws IOException {
        String prefix = "p".repeat(1_000);
        TreeMap<String, Value> entries = new TreeMap<>();
        for (int i = 0; i < 32; i++) {
            entries.put(prefix + "%03d".formatted(i), Value.put(Bytes.EMPTY));
        }
        BlockBuilder builder = new BlockBuilder(16);
        entries.forEach((k, v) -> builder.add(utf8(k), v));
        byte[] encoded = builder.finish();
        // Two restart points store the prefix in full; the other 30 keys store only 3 bytes each.
        assertThat(encoded.length).isLessThan(2 * 1_003 + 30 * 10 + 100);
        assertThat(drain(new Block(encoded))).containsExactlyElementsOf(describe(entries));
    }

    @Test
    void keysMustStrictlyIncrease() {
        BlockBuilder builder = new BlockBuilder(16);
        builder.add(utf8("b"), Value.put(Bytes.EMPTY));
        assertThatThrownBy(() -> builder.add(utf8("b"), Value.put(Bytes.EMPTY))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.add(utf8("a"), Value.put(Bytes.EMPTY))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void estimatedSizeIsTheFinishedSize() {
        BlockBuilder builder = new BlockBuilder(4);
        for (int i = 0; i < 37; i++) {
            builder.add(utf8("key" + (char) ('a' + i)), Value.put(new byte[i]));
            assertThat(builder.estimatedSize()).isPositive();
        }
        int estimate = builder.estimatedSize();
        assertThat(builder.finish()).hasSize(estimate);
    }

    @Test
    void resetStartsAFreshBlock() throws IOException {
        BlockBuilder builder = new BlockBuilder(16);
        builder.add(utf8("z"), Value.put(Bytes.EMPTY));
        builder.finish();
        builder.reset();
        builder.add(utf8("a"), Value.put(utf8("1")));
        assertThat(drain(new Block(builder.finish()))).containsExactly("a=PUT(\"1\")");
    }

    @Test
    void everyByteFlipIsCorruption() {
        TreeMap<String, Value> entries = new TreeMap<>();
        for (int i = 0; i < 40; i++) {
            entries.put("k%03d".formatted(i), i % 7 == 0 ? Value.TOMBSTONE : Value.put(utf8("v" + i)));
        }
        BlockBuilder builder = new BlockBuilder(4);
        entries.forEach((k, v) -> builder.add(utf8(k), v));
        byte[] encoded = builder.finish();
        for (int offset = 0; offset < encoded.length; offset++) {
            byte[] damaged = encoded.clone();
            damaged[offset] ^= (byte) 0x5A;
            assertThatThrownBy(() -> new Block(damaged)).as("flip at %d", offset).isInstanceOf(CorruptionException.class);
        }
        assertThatThrownBy(() -> new Block(Arrays.copyOf(encoded, 7))).isInstanceOf(CorruptionException.class);
    }

    @Property
    void matchesATreeMap(@ForAll("contents") TreeMap<byte[], Value> contents,
                         @ForAll @IntRange(min = 1, max = 20) int restartInterval,
                         @ForAll("probes") List<byte[]> probes) throws IOException {
        BlockBuilder builder = new BlockBuilder(restartInterval);
        contents.forEach(builder::add);
        Block block = new Block(builder.finish());

        List<String> expected = new ArrayList<>();
        contents.forEach((k, v) -> expected.add(Bytes.hex(k) + "=" + v));
        List<String> actual = new ArrayList<>();
        BlockIterator it = block.iterator();
        for (it.seekToFirst(); it.isValid(); it.next()) {
            actual.add(Bytes.hex(it.key()) + "=" + it.value());
        }
        assertThat(actual).containsExactlyElementsOf(expected);

        for (byte[] probe : probes) {
            it.seek(probe);
            byte[] ceiling = contents.ceilingKey(probe);
            assertThat(it.isValid() ? Bytes.hex(it.key()) : null)
                    .as("seek %s", Bytes.describe(probe))
                    .isEqualTo(ceiling == null ? null : Bytes.hex(ceiling));
        }
    }

    @Provide
    Arbitrary<TreeMap<byte[], Value>> contents() {
        Arbitrary<byte[]> keys = keys();
        Arbitrary<Value> values = Arbitraries.oneOf(
                Arbitraries.bytes().array(byte[].class).ofMaxSize(20).map(Value::put),
                Arbitraries.just(Value.TOMBSTONE));
        return Combinators.combine(keys, values).as(Map::entry).list().ofMaxSize(200).map(list -> {
            TreeMap<byte[], Value> map = new TreeMap<>(Bytes.COMPARATOR);
            list.forEach(e -> map.put(e.getKey(), e.getValue()));
            return map;
        });
    }

    @Provide
    Arbitrary<List<byte[]>> probes() {
        return keys().list().ofMaxSize(30);
    }

    /** Short keys with shared prefixes ("1", "10", "100") and high bytes. */
    private static Arbitrary<byte[]> keys() {
        return Arbitraries.oneOf(
                Arbitraries.integers().between(0, 400).map(i -> utf8(Integer.toString(i))),
                Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(4));
    }

    private static Block build(int restartInterval, Map<String, Value> entries) throws CorruptionException {
        BlockBuilder builder = new BlockBuilder(restartInterval);
        new TreeMap<>(entries).forEach((k, v) -> builder.add(utf8(k), v));
        return new Block(builder.finish());
    }

    private static List<String> drain(Block block) throws IOException {
        List<String> out = new ArrayList<>();
        BlockIterator it = block.iterator();
        for (it.seekToFirst(); it.isValid(); it.next()) {
            out.add(Bytes.string(it.key()) + "=" + it.value());
        }
        return out;
    }

    private static List<String> describe(Map<String, Value> entries) {
        List<String> out = new ArrayList<>();
        entries.forEach((k, v) -> out.add(k + "=" + v));
        return out;
    }
}
