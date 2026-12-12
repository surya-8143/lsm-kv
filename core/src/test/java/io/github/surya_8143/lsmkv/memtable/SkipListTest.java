package io.github.surya_8143.lsmkv.memtable;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.random.RandomGenerator;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

class SkipListTest {

    @Test
    void emptyList() {
        SkipList list = new SkipList(new SplittableRandom(1));
        assertThat(list.size()).isZero();
        assertThat(list.isEmpty()).isTrue();
        assertThat(list.get(utf8("a"))).isNull();
        assertThat(list.seekCeiling(utf8("a"))).isNull();
        assertThat(list.first()).isNull();
        assertThat(list.approximateBytes()).isZero();
        list.checkInvariants();
    }

    @Test
    void getReturnsWhatWasPut() {
        SkipList list = new SkipList(new SplittableRandom(1));
        assertThat(list.put(utf8("b"), put("2"))).isNull();
        assertThat(list.put(utf8("a"), put("1"))).isNull();
        assertThat(list.put(utf8("c"), put("3"))).isNull();

        assertThat(list.get(utf8("a"))).isEqualTo(put("1"));
        assertThat(list.get(utf8("b"))).isEqualTo(put("2"));
        assertThat(list.get(utf8("c"))).isEqualTo(put("3"));
        assertThat(list.get(utf8("d"))).isNull();
        assertThat(list.get(utf8("ab"))).isNull();
        assertThat(list.size()).isEqualTo(3);
        list.checkInvariants();
    }

    @Test
    void putReplacesTheValueOfAnExistingKey() {
        SkipList list = new SkipList(new SplittableRandom(1));
        list.put(utf8("k"), put("old"));
        long before = list.approximateBytes();

        assertThat(list.put(utf8("k"), put("newer"))).isEqualTo(put("old"));

        assertThat(list.get(utf8("k"))).isEqualTo(put("newer"));
        assertThat(list.size()).isEqualTo(1);
        assertThat(list.approximateBytes()).isEqualTo(before + "newer".length() - "old".length());
        list.checkInvariants();
    }

    @Test
    void storesTombstonesLikeAnyOtherValue() {
        SkipList list = new SkipList(new SplittableRandom(1));
        list.put(utf8("k"), put("v"));
        assertThat(list.put(utf8("k"), Value.TOMBSTONE)).isEqualTo(put("v"));
        assertThat(list.get(utf8("k"))).isEqualTo(Value.TOMBSTONE);
        assertThat(list.size()).isEqualTo(1);
    }

    @Test
    void seekCeilingFindsTheFirstKeyAtOrAfterTheTarget() {
        SkipList list = new SkipList(new SplittableRandom(1));
        for (String k : List.of("b", "d", "f")) {
            list.put(utf8(k), put(k));
        }
        assertThat(keyAt(list.seekCeiling(utf8("a")))).as("before the first key").isEqualTo("b");
        assertThat(keyAt(list.seekCeiling(utf8("b")))).as("exactly a key").isEqualTo("b");
        assertThat(keyAt(list.seekCeiling(utf8("c")))).as("between keys").isEqualTo("d");
        assertThat(keyAt(list.seekCeiling(utf8("d0")))).as("just after a key").isEqualTo("f");
        assertThat(keyAt(list.seekCeiling(utf8("f")))).as("the last key").isEqualTo("f");
        assertThat(list.seekCeiling(utf8("g"))).as("after the last key").isNull();
        assertThat(keyAt(list.seekCeiling(Bytes.EMPTY))).as("the empty key").isEqualTo("b");
    }

    @Test
    void levelZeroIteratesInUnsignedOrder() {
        SkipList list = new SkipList(new SplittableRandom(7));
        List<byte[]> keys = List.of(utf8("k2"), new byte[] {(byte) 0x80}, utf8("k10"), new byte[] {0x7F},
                utf8("k1"), new byte[] {(byte) 0xFF, 0x00}, new byte[] {0x00});
        for (byte[] k : keys) {
            list.put(k, Value.put(k));
        }
        List<String> order = new ArrayList<>();
        for (SkipList.Node n = list.first(); n != null; n = n.next(0)) {
            order.add(Bytes.hex(n.key()));
        }
        assertThat(order).containsExactly("00", "6b31", "6b3130", "6b32", "7f", "80", "ff00");
    }

    @Test
    void approximateBytesCountsKeysValuesAndNodeOverhead() {
        SkipList list = new SkipList(new SplittableRandom(3));
        SplittableRandom data = new SplittableRandom(4);
        long payload = 0;
        for (int i = 0; i < 1000; i++) {
            byte[] key = randomBytes(data, 1 + data.nextInt(20));
            byte[] value = randomBytes(data, data.nextInt(50));
            if (list.get(key) == null) {
                payload += key.length + value.length;
                list.put(key, Value.put(value));
            }
        }
        long towers = 0;
        for (int count : list.levelCounts()) {
            towers += count;
        }
        assertThat(list.approximateBytes()).isEqualTo(payload + 16 * towers + 48L * list.size());
    }

    @Test
    void invariantsHoldAfterManyRandomInserts() {
        for (long seed = 0; seed < 5; seed++) {
            SkipList list = new SkipList(new SplittableRandom(seed));
            SplittableRandom data = new SplittableRandom(seed + 100);
            for (int i = 0; i < 10_000; i++) {
                list.put(randomBytes(data, 1 + data.nextInt(6)), Value.put(Bytes.EMPTY));
            }
            list.checkInvariants();
        }
    }

    @Test
    void checkInvariantsDetectsALevelOutOfOrder() {
        SkipList list = new SkipList(new SplittableRandom(1));
        for (String k : List.of("a", "b", "c")) {
            list.put(utf8(k), put(k));
        }
        // Re-link level 0 as a -> c -> b.
        SkipList.Node a = list.seekCeiling(utf8("a"));
        SkipList.Node b = list.seekCeiling(utf8("b"));
        SkipList.Node c = list.seekCeiling(utf8("c"));
        a.next.set(0, c);
        c.next.set(0, b);
        b.next.set(0, null);
        assertThatThrownBy(list::checkInvariants)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not strictly increasing");
    }

    @Test
    void checkInvariantsDetectsANodeMissingFromALowerLevel() {
        SkipList list = new SkipList(new SplittableRandom(1));
        for (int i = 0; i < 200; i++) {
            list.put(utf8("k%03d".formatted(i)), put("v"));
        }
        // Unlink a tall node from level 0 only, so level 1 holds a node level 0 doesn't.
        SkipList.Node pred = list.head();
        while (pred.next(0).height() < 2) {
            pred = pred.next(0);
        }
        pred.next.set(0, pred.next(0).next(0));
        assertThatThrownBy(list::checkInvariants)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("missing from level 0");
    }

    @Test
    void meanNodeHeightIsFourThirds() {
        // With promotion probability p = 1/4, height is geometric with mean 1/(1-p) = 4/3.
        int n = 100_000;
        SkipList list = new SkipList(new SplittableRandom(42));
        for (int i = 0; i < n; i++) {
            list.put(bigEndian(i), Value.put(Bytes.EMPTY));
        }
        int[] counts = list.levelCounts();
        long towers = 0;
        for (int count : counts) {
            towers += count;
        }
        assertThat(counts[0]).isEqualTo(n);
        assertThat((double) towers / n).isCloseTo(4.0 / 3.0, within(0.05));
        assertThat((double) counts[1] / counts[0]).as("fraction promoted to level 1").isCloseTo(0.25, within(0.01));
        list.checkInvariants();
    }

    @Test
    void heightIsCappedAtTwelve() {
        RandomGenerator alwaysPromote = () -> 0L;
        SkipList list = new SkipList(alwaysPromote);
        for (int i = 0; i < 50; i++) {
            list.put(bigEndian(i), Value.put(Bytes.EMPTY));
        }
        int[] counts = list.levelCounts();
        assertThat(counts).hasSize(SkipList.MAX_HEIGHT).containsOnly(50);
        list.checkInvariants();
    }

    @Property
    void behavesLikeATreeMap(@ForAll("puts") List<Map.Entry<byte[], Value>> puts,
                             @ForAll("probes") List<byte[]> probes,
                             @ForAll long seed) {
        SkipList list = new SkipList(new SplittableRandom(seed));
        TreeMap<byte[], Value> model = new TreeMap<>(Bytes.COMPARATOR);
        for (Map.Entry<byte[], Value> put : puts) {
            assertThat(list.put(put.getKey(), put.getValue())).isEqualTo(model.put(put.getKey(), put.getValue()));
        }

        list.checkInvariants();
        assertThat(list.size()).isEqualTo(model.size());
        for (byte[] key : model.keySet()) {
            assertThat(list.get(key)).isEqualTo(model.get(key));
        }
        for (byte[] probe : probes) {
            assertThat(list.get(probe)).isEqualTo(model.get(probe));
            byte[] expected = model.ceilingKey(probe);
            SkipList.Node actual = list.seekCeiling(probe);
            assertThat(actual == null ? null : Bytes.hex(actual.key()))
                    .as("ceiling of %s", Bytes.describe(probe))
                    .isEqualTo(expected == null ? null : Bytes.hex(expected));
        }
        List<String> iterated = new ArrayList<>();
        for (SkipList.Node n = list.first(); n != null; n = n.next(0)) {
            iterated.add(Bytes.hex(n.key()) + "=" + n.value());
        }
        List<String> expected = new ArrayList<>();
        model.forEach((k, v) -> expected.add(Bytes.hex(k) + "=" + v));
        assertThat(iterated).containsExactlyElementsOf(expected);
    }

    @Provide
    Arbitrary<List<Map.Entry<byte[], Value>>> puts() {
        Arbitrary<Value> values = Arbitraries.oneOf(
                Arbitraries.bytes().array(byte[].class).ofMaxSize(8).map(Value::put),
                Arbitraries.just(Value.TOMBSTONE));
        return Combinators.combine(keys(), values).as(Map::entry).list().ofMaxSize(200);
    }

    @Provide
    Arbitrary<List<byte[]>> probes() {
        return Arbitraries.oneOf(keys(), Arbitraries.just(Bytes.EMPTY)).list().ofMaxSize(50);
    }

    /** Decimal strings share prefixes ("1", "10", "100"); short random arrays include high bytes. */
    private static Arbitrary<byte[]> keys() {
        return Arbitraries.oneOf(
                Arbitraries.integers().between(0, 300).map(i -> utf8(Integer.toString(i))),
                Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(3));
    }

    private static Value put(String s) {
        return Value.put(utf8(s));
    }

    private static String keyAt(SkipList.Node node) {
        return node == null ? null : Bytes.string(node.key());
    }

    private static byte[] bigEndian(int i) {
        return new byte[] {(byte) (i >>> 24), (byte) (i >>> 16), (byte) (i >>> 8), (byte) i};
    }

    private static byte[] randomBytes(SplittableRandom random, int length) {
        byte[] out = new byte[length];
        random.nextBytes(out);
        return out;
    }
}
