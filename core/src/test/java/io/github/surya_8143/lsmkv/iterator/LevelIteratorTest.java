package io.github.surya_8143.lsmkv.iterator;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.sstable.TableBuilder;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.TableCache;
import io.github.surya_8143.lsmkv.version.TableHandle;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LevelIteratorTest {

    @TempDir
    Path dir;

    private final List<TableHandle> tables = new ArrayList<>();

    /** Five tables "a".."e", each holding keys like "c00".."c19", tombstones on multiples of 7. */
    @BeforeEach
    void writeTables() throws IOException {
        TableCache cache = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        String prefixes = "abcde";
        for (int t = 0; t < prefixes.length(); t++) {
            long number = t + 1;
            TableBuilder builder = TableBuilder.create(NioEnv.INSTANCE, FileNames.tableFile(dir, number), number, Options.forTesting());
            for (int i = 0; i < 20; i++) {
                builder.add(utf8("%c%02d".formatted(prefixes.charAt(t), i)), i % 7 == 0 ? Value.TOMBSTONE : Value.put(utf8("v" + i)));
            }
            TableHandle handle = cache.open(builder.finish());
            handle.ref();
            tables.add(handle);
        }
    }

    @AfterEach
    void closeTables() {
        tables.forEach(TableHandle::unref);
    }

    @Test
    void iteratesEveryTableInOrderAsOneRun() throws IOException {
        try (LevelIterator it = new LevelIterator(tables)) {
            List<String> keys = new ArrayList<>();
            for (it.seekToFirst(); it.isValid(); it.next()) {
                keys.add(Bytes.string(it.key()));
            }
            assertThat(keys).hasSize(100).isSorted().startsWith("a00").endsWith("e19");
            assertThat(it.isValid()).isFalse();
        }
    }

    @Test
    void seekFindsTheOneTableThatCanHoldTheTarget() throws IOException {
        try (LevelIterator it = new LevelIterator(tables)) {
            it.seek(utf8("c07"));
            assertThat(Bytes.string(it.key())).isEqualTo("c07");
            assertThat(it.value()).isEqualTo(Value.TOMBSTONE);
            assertThat(it.tableIndexForTesting()).isEqualTo(2);

            it.seek(utf8("b5"));
            assertThat(Bytes.string(it.key())).as("past the end of b: the first key of c").isEqualTo("c00");

            it.seek(utf8("b19"));
            assertThat(Bytes.string(it.key())).isEqualTo("b19");
            it.next();
            assertThat(Bytes.string(it.key())).as("next walks into the following table").isEqualTo("c00");

            it.seek(utf8("0"));
            assertThat(Bytes.string(it.key())).isEqualTo("a00");

            it.seek(utf8("f"));
            assertThat(it.isValid()).isFalse();
            assertThatThrownBy(it::key).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void matchesAMergeOfTheSameTables() throws IOException {
        List<InternalIterator> sources = new ArrayList<>();
        tables.forEach(t -> sources.add(t.reader().iterator()));
        try (LevelIterator level = new LevelIterator(tables); MergingIterator merged = new MergingIterator(sources)) {
            level.seek(utf8("b10"));
            merged.seek(utf8("b10"));
            while (merged.isValid()) {
                assertThat(level.isValid()).isTrue();
                assertThat(level.key()).isEqualTo(merged.key());
                assertThat(level.value()).isEqualTo(merged.value());
                level.next();
                merged.next();
            }
            assertThat(level.isValid()).isFalse();
        }
    }

    @Test
    void anEmptyLevelIsNeverValid() throws IOException {
        try (LevelIterator it = new LevelIterator(List.of())) {
            it.seekToFirst();
            assertThat(it.isValid()).isFalse();
            it.seek(utf8("x"));
            assertThat(it.isValid()).isFalse();
        }
    }
}
