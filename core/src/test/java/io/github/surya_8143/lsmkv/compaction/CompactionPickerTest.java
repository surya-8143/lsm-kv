package io.github.surya_8143.lsmkv.compaction;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import io.github.surya_8143.lsmkv.CompactionStyle;
import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.FileMeta;
import io.github.surya_8143.lsmkv.version.TableHandle;
import io.github.surya_8143.lsmkv.version.Version;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.Test;

class CompactionPickerTest {

    /** level1MaxBytes 1,000 bytes, x10 per level, L0 trigger 4. */
    private final Options options = Options.forTesting().toBuilder().level1MaxBytes(1_000).levelMultiplier(10).build();
    private final CompactionPicker picker = new CompactionPicker(options);

    @Test
    void levelBudgetsGrowByTheMultiplier() {
        assertThat(picker.maxBytesForLevel(1)).isEqualTo(1_000);
        assertThat(picker.maxBytesForLevel(2)).isEqualTo(10_000);
        assertThat(picker.maxBytesForLevel(6)).isEqualTo(100_000_000);
    }

    @Test
    void scoresCountLevelZeroFilesAndDeeperLevelBytes() throws IOException {
        Version v = version(new VersionEdit()
                .addFile(0, file(10, "a", "z", 1)).addFile(0, file(11, "a", "z", 1))
                .addFile(1, file(5, "a", "c", 600)).addFile(1, file(6, "d", "f", 900))
                .addFile(2, file(3, "a", "z", 5_000))
                .addFile(6, file(1, "a", "z", 1_000_000_000)));
        double[] scores = picker.scores(v);
        assertThat(scores[0]).isEqualTo(0.5);
        assertThat(scores[1]).isCloseTo(1.5, within(1e-9));
        assertThat(scores[2]).isCloseTo(0.5, within(1e-9));
        assertThat(scores[6]).as("the last level is never compacted").isZero();
        assertThat(picker.needsCompaction(v)).isTrue();
        Compaction c = picker.pick(v, level -> null);
        assertThat(c.level()).isEqualTo(1);
        assertThat(numbers(c.inputs())).containsExactly(5L);
        assertThat(numbers(c.nextInputs())).as("overlaps a..c").containsExactly(3L);
        assertThat(c.isTrivialMove()).isFalse();
    }

    @Test
    void nothingIsPickedBelowAScoreOfOne() throws IOException {
        Version v = version(new VersionEdit().addFile(0, file(1, "a", "b", 10)).addFile(1, file(2, "c", "d", 999)));
        assertThat(picker.needsCompaction(v)).isFalse();
        assertThat(picker.pick(v, level -> null)).isNull();
    }

    @Test
    void levelZeroTakesAllItsFilesAndEveryOverlappingLevelOneFile() throws IOException {
        Version v = version(new VersionEdit()
                .addFile(0, file(20, "c", "e", 1)).addFile(0, file(21, "m", "p", 1))
                .addFile(0, file(22, "d", "f", 1)).addFile(0, file(23, "a", "b", 1))
                .addFile(1, file(2, "a", "a", 1)).addFile(1, file(3, "g", "h", 1))
                .addFile(1, file(4, "o", "q", 1)).addFile(1, file(5, "x", "z", 1)));
        Compaction c = picker.pick(v, level -> null);
        assertThat(c.level()).isZero();
        assertThat(c.outputLevel()).isEqualTo(1);
        assertThat(numbers(c.inputs())).as("newest first").containsExactly(23L, 22L, 21L, 20L);
        assertThat(numbers(c.nextInputs())).as("a..p overlaps 2, 3 and 4").containsExactly(2L, 3L, 4L);
        assertThat(Bytes.string(c.largestInputKey())).isEqualTo("p");
    }

    @Test
    void deeperLevelsAreCompactedRoundRobinFromTheCompactPointer() throws IOException {
        Version v = version(new VersionEdit()
                .addFile(1, file(1, "a", "c", 500)).addFile(1, file(2, "d", "f", 500)).addFile(1, file(3, "g", "i", 500)));
        assertThat(numbers(picker.pick(v, level -> null).inputs())).as("no pointer: the first file").containsExactly(1L);
        assertThat(numbers(picker.pick(v, level -> utf8("c")).inputs())).as("the file after c").containsExactly(2L);
        assertThat(numbers(picker.pick(v, level -> utf8("e")).inputs())).as("the file containing e is next").containsExactly(2L);
        assertThat(numbers(picker.pick(v, level -> utf8("i")).inputs())).as("past the end: wrap around").containsExactly(1L);
        Compaction c = picker.pick(v, level -> utf8("f"));
        assertThat(numbers(c.inputs())).containsExactly(3L);
        assertThat(c.isTrivialMove()).as("nothing overlaps on level 2").isTrue();
        assertThat(c.edit(List.of()).compactPointers().get(1)).isEqualTo(utf8("i"));
    }

    @Test
    void wholeLevelManualCompactionsAreNeverTrivialMoves() throws IOException {
        Version v = version(new VersionEdit().addFile(3, file(1, "a", "c", 1)));
        Compaction c = picker.pickWholeLevel(v, 3);
        assertThat(c.manual()).isTrue();
        assertThat(c.isTrivialMove()).isFalse();
        assertThat(picker.pickWholeLevel(v, 2)).as("empty level").isNull();
    }

    @Test
    void aKeyIsAtItsBaseLevelWhenNoDeeperFileCoversIt() throws IOException {
        Version v = version(new VersionEdit()
                .addFile(0, file(9, "a", "z", 1))
                .addFile(2, file(5, "c", "e", 1)).addFile(2, file(6, "k", "m", 1))
                .addFile(4, file(3, "x", "y", 1)));
        Compaction fromL0 = picker.pickWholeLevel(v, 0);
        assertThat(fromL0.isBaseLevelForKey(utf8("d"))).as("L2 has c..e").isFalse();
        assertThat(fromL0.isBaseLevelForKey(utf8("f"))).isTrue();
        assertThat(fromL0.isBaseLevelForKey(utf8("m"))).as("bounds are inclusive").isFalse();
        assertThat(fromL0.isBaseLevelForKey(utf8("x"))).as("L4 has x..y").isFalse();
        Compaction fromL2 = picker.pickWholeLevel(v, 2);
        assertThat(fromL2.isBaseLevelForKey(utf8("d"))).as("only levels below L3 count").isTrue();
        assertThat(fromL2.isBaseLevelForKey(utf8("y"))).isFalse();
    }

    /** Universal: at least 4 runs (the L0 trigger), size ratio 1.2, fallback from 8 runs (the slowdown trigger). */
    private final CompactionPicker universal = new CompactionPicker(
            Options.forTesting().toBuilder().compactionStyle(CompactionStyle.UNIVERSAL).build());

    @Test
    void universalMergesTheLongestNewestWindowWithinTheSizeRatio() throws IOException {
        // Newest first: 10, 10, 10, 100. 10 <= 1.2 x 10, then 10 <= 1.2 x 20, but 100 > 1.2 x 30.
        Version v = runs(10, 10, 10, 100);
        assertThat(universal.needsCompaction(v)).isTrue();
        Compaction c = universal.pick(v, level -> null);
        assertThat(numbers(c.inputs())).as("the three newest runs").containsExactly(4L, 3L, 2L);
        assertThat(c.level()).isZero();
        assertThat(c.outputLevel()).as("the merged run stays a level-0 table").isZero();
        assertThat(c.nextInputs()).isEmpty();
        assertThat(c.isTrivialMove()).isFalse();
        assertThat(c.splitsOutputs()).as("one table per run").isFalse();
        assertThat(c.isBaseLevelForKey(utf8("m"))).as("run 1 is older and may hold the key").isFalse();

        VersionEdit edit = c.edit(List.of(file(9, "a", "z", 30)));
        assertThat(edit.deleted()).extracting(VersionEdit.DeletedFile::level).containsOnly(0);
        assertThat(edit.deleted()).extracting(VersionEdit.DeletedFile::number).containsExactlyInAnyOrder(4L, 3L, 2L);
        assertThat(edit.added()).extracting(VersionEdit.LeveledFile::level).containsExactly(0);
        assertThat(edit.compactPointers()).isEmpty();
    }

    @Test
    void universalWaitsUntilThereAreEnoughRuns() throws IOException {
        Version v = runs(10, 10, 10);
        assertThat(universal.needsCompaction(v)).isFalse();
        assertThat(universal.pick(v, level -> null)).isNull();
    }

    @Test
    void universalLeavesRunsAloneWhenTheNextOneIsTooLarge() throws IOException {
        // 13 > 1.2 x 10: the window would hold only the newest run.
        Version v = runs(10, 13, 100, 1_000);
        assertThat(universal.pick(v, level -> null)).isNull();
        assertThat(universal.needsCompaction(v)).isFalse();
    }

    @Test
    void universalMergesTheNewestRunsAnywayOnceRunsPileUpToTheSlowdownTrigger() throws IOException {
        // No window qualifies, but 8 runs would soon stall writes (and 12 would stop them for good).
        Version v = runs(1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000);
        Compaction c = universal.pick(v, level -> null);
        assertThat(numbers(c.inputs())).as("8 - 4 + 2 = 6 newest, leaving 3 runs").containsExactly(8L, 7L, 6L, 5L, 4L, 3L);
        assertThat(c.isBaseLevelForKey(utf8("m"))).isFalse();
    }

    @Test
    void universalDropsTombstonesOnlyWhenTheWindowIncludesTheOldestRun() throws IOException {
        Version v = runs(10, 10, 10, 10);
        Compaction c = universal.pick(v, level -> null);
        assertThat(numbers(c.inputs())).containsExactly(4L, 3L, 2L, 1L);
        assertThat(c.isBaseLevelForKey(utf8("m"))).isTrue();
    }

    @Test
    void manualUniversalCompactionMergesEveryRun() throws IOException {
        Version v = runs(10, 1_000);
        Compaction c = universal.pickWholeLevel(v, 0);
        assertThat(c.manual()).isTrue();
        assertThat(numbers(c.inputs())).containsExactly(2L, 1L);
        assertThat(c.isBaseLevelForKey(utf8("m"))).isTrue();
        assertThat(universal.pickWholeLevel(v, 1)).as("universal keeps everything on level 0").isNull();
        assertThat(universal.pickWholeLevel(runs(5), 0).inputs()).as("one run is rewritten too, dropping tombstones").hasSize(1);
    }

    /** Level-0 runs with the given sizes, newest first: the newest gets the highest file number. */
    private static Version runs(long... sizesNewestFirst) throws IOException {
        VersionEdit edit = new VersionEdit();
        for (int i = 0; i < sizesNewestFirst.length; i++) {
            edit.addFile(0, file(sizesNewestFirst.length - i, "a", "z", sizesNewestFirst[i]));
        }
        return version(edit);
    }

    private static Version version(VersionEdit edit) throws IOException {
        Version v = Version.empty(7).apply(edit, TableHandle::unopened);
        v.checkInvariants();
        return v;
    }

    private static FileMeta file(long number, String smallest, String largest, long size) {
        return new FileMeta(number, size, utf8(smallest), utf8(largest), 1);
    }

    private static List<Long> numbers(List<TableHandle> tables) {
        return tables.stream().map(TableHandle::number).toList();
    }
}
