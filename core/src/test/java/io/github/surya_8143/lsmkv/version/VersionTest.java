package io.github.surya_8143.lsmkv.version;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import org.junit.jupiter.api.Test;

class VersionTest {

    @Test
    void startsEmpty() {
        Version v = Version.empty(7);
        assertThat(v.numLevels()).isEqualTo(7);
        assertThat(v.totalFiles()).isZero();
        assertThat(v.files(0)).isEmpty();
        assertThat(v.levelBytes(3)).isZero();
    }

    @Test
    void levelZeroIsNewestFirstAndDeeperLevelsAreSortedByKey() throws IOException {
        VersionEdit edit = new VersionEdit()
                .addFile(0, file(3, "a", "m"))
                .addFile(0, file(9, "c", "z"))
                .addFile(0, file(5, "b", "d"))
                .addFile(1, file(4, "p", "t"))
                .addFile(1, file(2, "a", "f"));
        Version v = Version.empty(7).apply(edit, TableHandle::unopened);

        assertThat(v.files(0)).extracting(FileMeta::number).containsExactly(9L, 5L, 3L);
        assertThat(v.files(1)).extracting(FileMeta::number).containsExactly(2L, 4L);
        assertThat(v.handles(1)).extracting(TableHandle::number).containsExactly(2L, 4L);
        assertThat(v.totalFiles()).isEqualTo(5);
        assertThat(v.levelBytes(0)).isEqualTo(300);
        v.checkInvariants();
    }

    @Test
    void applyingAnEditLeavesTheOriginalUnchanged() throws IOException {
        Version before = Version.empty(7).apply(new VersionEdit().addFile(0, file(1, "a", "b")), TableHandle::unopened);
        Version after = before.apply(new VersionEdit().deleteFile(0, 1).addFile(1, file(2, "a", "b")), TableHandle::unopened);

        assertThat(before.files(0)).hasSize(1);
        assertThat(after.files(0)).isEmpty();
        assertThat(after.files(1)).extracting(FileMeta::number).containsExactly(2L);
    }

    @Test
    void rejectsDuplicatesAndDeletingMissingFiles() throws IOException {
        Version v = Version.empty(7).apply(new VersionEdit().addFile(0, file(1, "a", "b")), TableHandle::unopened);
        assertThatThrownBy(() -> v.apply(new VersionEdit().addFile(1, file(1, "c", "d")), TableHandle::unopened))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already");
        assertThatThrownBy(() -> v.apply(new VersionEdit().deleteFile(0, 42), TableHandle::unopened))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("42");
        assertThatThrownBy(() -> v.apply(new VersionEdit().addFile(7, file(2, "a", "b")), TableHandle::unopened))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void checkInvariantsCatchesOverlappingFilesInADeeperLevel() throws IOException {
        Version v = Version.empty(7).apply(new VersionEdit()
                .addFile(1, file(1, "a", "m"))
                .addFile(1, file(2, "k", "z")), TableHandle::unopened);
        assertThatThrownBy(v::checkInvariants).isInstanceOf(IllegalStateException.class).hasMessageContaining("overlap");
    }

    @Test
    void aVersionHoldsOneReferenceOnEachOfItsTablesUntilReleased() throws IOException {
        TableHandle shared = TableHandle.unopened(file(1, "a", "b"));
        TableHandle dropped = TableHandle.unopened(file(2, "c", "d"));
        TableHandle added = TableHandle.unopened(file(3, "e", "f"));
        Version first = Version.empty(7).apply(new VersionEdit().addFile(0, file(1, "a", "b")).addFile(0, file(2, "c", "d")),
                meta -> meta.number() == 1 ? shared : dropped);
        Version second = first.apply(new VersionEdit().deleteFile(0, 2).addFile(0, file(3, "e", "f")), meta -> added);

        assertThat(shared.refCount()).as("held by both versions").isEqualTo(2);
        assertThat(dropped.refCount()).isEqualTo(1);
        first.unref();
        assertThat(shared.refCount()).isEqualTo(1);
        assertThat(dropped.refCount()).as("released and closed").isEqualTo(-1);
        second.unref();
        assertThat(shared.refCount()).isEqualTo(-1);
        assertThat(added.refCount()).isEqualTo(-1);
        assertThatThrownBy(second::ref).isInstanceOf(IllegalStateException.class);
    }

    static FileMeta file(long number, String smallest, String largest) {
        return new FileMeta(number, 100, utf8(smallest), utf8(largest), 10);
    }
}
