package io.github.surya_8143.lsmkv.sstable;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.testkit.TempDirs;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TableTest {

    private static final Env ENV = NioEnv.INSTANCE;
    private static final Options OPTIONS = Options.forTesting();

    /** One directory for all property tries; each try overwrites its own numbered file. */
    private static Path propertyDir;
    private static final AtomicLong TRY = new AtomicLong();

    @TempDir
    Path dir;

    @BeforeContainer
    static void createPropertyDir() throws IOException {
        propertyDir = TempDirs.create("tables");
    }

    @AfterContainer
    static void deletePropertyDir() throws IOException {
        TempDirs.deleteRecursively(propertyDir);
    }

    @Test
    void aSingleEntryTable() throws IOException {
        TreeMap<byte[], Value> entries = entries(Map.of("only", Value.put(utf8("value"))));
        FileMeta meta = write(dir.resolve("000001.sst"), 1, entries);
        assertThat(meta.entries()).isEqualTo(1);
        assertThat(Bytes.string(meta.smallest())).isEqualTo("only");
        assertThat(Bytes.string(meta.largest())).isEqualTo("only");
        try (TableReader table = TableReader.open(ENV, dir.resolve("000001.sst"), 1)) {
            assertThat(table.get(utf8("only"))).isEqualTo(Value.put(utf8("value")));
            assertThat(table.get(utf8("a"))).isNull();
            assertThat(table.get(utf8("z"))).isNull();
            assertThat(table.blockCount()).isEqualTo(1);
        }
    }

    @Test
    void manyBlocksWithTombstonesAndValuesLargerThanABlock() throws IOException {
        TreeMap<byte[], Value> entries = new TreeMap<>(Bytes.COMPARATOR);
        for (int i = 0; i < 300; i++) {
            Value v = i % 13 == 0 ? Value.TOMBSTONE
                    : i % 50 == 1 ? Value.put(new byte[1_000])
                    : Value.put(utf8("value-" + i));
            entries.put(utf8("key%04d".formatted(i)), v);
        }
        Path path = dir.resolve("000007.sst");
        FileMeta meta = write(path, 7, entries);

        assertThat(meta.number()).isEqualTo(7);
        assertThat(meta.size()).isEqualTo(Files.size(path));
        assertThat(meta.entries()).isEqualTo(300);
        assertThat(Bytes.string(meta.smallest())).isEqualTo("key0000");
        assertThat(Bytes.string(meta.largest())).isEqualTo("key0299");
        try (TableReader table = TableReader.open(ENV, path, 7)) {
            assertThat(table.blockCount()).as("256-byte blocks").isGreaterThan(20);
            assertThat(table.entries()).isEqualTo(300);
            assertThat(readAll(table)).containsExactlyElementsOf(describe(entries));
            for (Map.Entry<byte[], Value> e : entries.entrySet()) {
                assertThat(table.get(e.getKey())).isEqualTo(e.getValue());
            }
            for (int i = 0; i < 1_000; i++) {
                assertThat(table.get(utf8("key%04d!".formatted(i)))).as("absent key").isNull();
            }
        }
    }

    @Test
    void seeksLandOnTheFirstKeyAtOrAfterTheTarget() throws IOException {
        TreeMap<byte[], Value> entries = new TreeMap<>(Bytes.COMPARATOR);
        for (int i = 0; i < 200; i += 2) {
            entries.put(utf8("k%03d".formatted(i)), Value.put(utf8("v")));
        }
        Path path = dir.resolve("000002.sst");
        write(path, 2, entries);
        try (TableReader table = TableReader.open(ENV, path, 2);
             TableIterator it = table.iterator()) {
            for (int i = 0; i < 200; i++) {
                byte[] target = utf8("k%03d".formatted(i));
                it.seek(target);
                byte[] expected = entries.ceilingKey(target);
                assertThat(it.isValid() ? Bytes.string(it.key()) : null)
                        .as("seek %d", i).isEqualTo(expected == null ? null : Bytes.string(expected));
            }
            it.seek(utf8("a"));
            assertThat(Bytes.string(it.key())).isEqualTo("k000");
            it.seek(utf8("z"));
            assertThat(it.isValid()).isFalse();
        }
    }

    @Test
    void finishingAnEmptyTableIsAnError() throws IOException {
        Path path = dir.resolve("000003.sst");
        TableBuilder builder = TableBuilder.create(ENV, path, 3, OPTIONS);
        assertThatThrownBy(builder::finish).isInstanceOf(IllegalStateException.class);
        builder.abandon();
        assertThat(Files.exists(path)).isFalse();
    }

    @Test
    void keysMustStrictlyIncreaseAndAbandonDeletesThePartialFile() throws IOException {
        Path path = dir.resolve("000004.sst");
        TableBuilder builder = TableBuilder.create(ENV, path, 4, OPTIONS);
        builder.add(utf8("b"), Value.put(Bytes.EMPTY));
        assertThatThrownBy(() -> builder.add(utf8("a"), Value.put(Bytes.EMPTY)))
                .isInstanceOf(IllegalArgumentException.class);
        builder.abandon();
        assertThat(Files.exists(path)).isFalse();
    }

    @Test
    void aCorruptByteAnywhereIsDetectedAndNeverMisread() throws IOException {
        TreeMap<byte[], Value> entries = new TreeMap<>(Bytes.COMPARATOR);
        for (int i = 0; i < 60; i++) {
            entries.put(utf8("key%03d".formatted(i)), i % 9 == 0 ? Value.TOMBSTONE : Value.put(utf8("value-" + i)));
        }
        Path original = dir.resolve("000005.sst");
        write(original, 5, entries);
        byte[] bytes = Files.readAllBytes(original);
        Path damaged = dir.resolve("000006.sst");

        for (int offset = 0; offset < bytes.length; offset++) {
            byte[] copy = bytes.clone();
            copy[offset] ^= (byte) 0x41;
            Files.write(damaged, copy);
            // Point lookups may succeed on undamaged blocks, but must never return a wrong value.
            try (TableReader table = TableReader.open(ENV, damaged, 6)) {
                for (Map.Entry<byte[], Value> e : entries.entrySet()) {
                    try {
                        Value v = table.get(e.getKey());
                        assertThat(v).as("flip at %d, key %s", offset, Bytes.describe(e.getKey())).isEqualTo(e.getValue());
                    } catch (CorruptionException expected) {
                        // Detected; fine.
                    }
                }
            } catch (CorruptionException expected) {
                // Detected at open; fine.
            }
            // Reading everything must hit the damage: every byte is covered by a checksum or the magic.
            int flipped = offset;
            assertThatThrownBy(() -> {
                try (TableReader table = TableReader.open(ENV, damaged, 6)) {
                    readAll(table);
                }
            }).as("flip at %d of %d", flipped, bytes.length).isInstanceOf(CorruptionException.class);
        }
    }

    @Test
    void aFileThatIsNotATableIsRejected() throws IOException {
        Path path = dir.resolve("000008.sst");
        Files.write(path, new byte[100]);
        assertThatThrownBy(() -> TableReader.open(ENV, path, 8))
                .isInstanceOf(CorruptionException.class).hasMessageContaining("not an LSM-KV table");
        Files.write(path, new byte[10]);
        assertThatThrownBy(() -> TableReader.open(ENV, path, 8)).isInstanceOf(CorruptionException.class);
    }

    @Property
    void roundTripsAnySortedContents(@ForAll("contents") TreeMap<byte[], Value> contents,
                                     @ForAll("probes") List<byte[]> probes) throws IOException {
        long number = TRY.incrementAndGet();
        Path path = propertyDir.resolve("%06d.sst".formatted(number));
        FileMeta meta = write(path, number, contents);
        try (TableReader table = TableReader.open(ENV, path, number)) {
            assertThat(meta.entries()).isEqualTo(contents.size());
            assertThat(meta.smallest()).isEqualTo(contents.firstKey());
            assertThat(meta.largest()).isEqualTo(contents.lastKey());
            assertThat(readAll(table)).containsExactlyElementsOf(describe(contents));
            try (TableIterator it = table.iterator()) {
                for (byte[] probe : probes) {
                    assertThat(table.get(probe)).isEqualTo(contents.get(probe));
                    it.seek(probe);
                    byte[] ceiling = contents.ceilingKey(probe);
                    assertThat(it.isValid() ? Bytes.hex(it.key()) : null)
                            .isEqualTo(ceiling == null ? null : Bytes.hex(ceiling));
                }
            }
        } finally {
            Files.deleteIfExists(path);
        }
    }

    @Provide
    Arbitrary<TreeMap<byte[], Value>> contents() {
        Arbitrary<Value> values = Arbitraries.frequencyOf(
                Tuple.of(6, Arbitraries.bytes().array(byte[].class).ofMaxSize(40).map(Value::put)),
                Tuple.of(1, Arbitraries.bytes().array(byte[].class).ofMinSize(300).ofMaxSize(700).map(Value::put)),
                Tuple.of(2, Arbitraries.just(Value.TOMBSTONE)));
        return Combinators.combine(keys(), values).as(Map::entry).list().ofMinSize(1).ofMaxSize(150).map(list -> {
            TreeMap<byte[], Value> map = new TreeMap<>(Bytes.COMPARATOR);
            list.forEach(e -> map.put(e.getKey(), e.getValue()));
            return map;
        });
    }

    @Provide
    Arbitrary<List<byte[]>> probes() {
        return keys().list().ofMaxSize(30);
    }

    private static Arbitrary<byte[]> keys() {
        return Arbitraries.oneOf(
                Arbitraries.integers().between(0, 500).map(i -> utf8(Integer.toString(i))),
                Arbitraries.bytes().array(byte[].class).ofMinSize(1).ofMaxSize(5));
    }

    private static FileMeta write(Path path, long number, TreeMap<byte[], Value> entries) throws IOException {
        TableBuilder builder = TableBuilder.create(ENV, path, number, OPTIONS);
        for (Map.Entry<byte[], Value> e : entries.entrySet()) {
            builder.add(e.getKey(), e.getValue());
        }
        return builder.finish();
    }

    private static List<String> readAll(TableReader table) throws IOException {
        List<String> out = new ArrayList<>();
        try (TableIterator it = table.iterator()) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                out.add(Bytes.hex(it.key()) + "=" + it.value());
            }
        }
        return out;
    }

    private static List<String> describe(TreeMap<byte[], Value> entries) {
        List<String> out = new ArrayList<>();
        entries.forEach((k, v) -> out.add(Bytes.hex(k) + "=" + v));
        return out;
    }

    private static TreeMap<byte[], Value> entries(Map<String, Value> map) {
        TreeMap<byte[], Value> out = new TreeMap<>(Bytes.COMPARATOR);
        map.forEach((k, v) -> out.put(utf8(k), v));
        return out;
    }
}
