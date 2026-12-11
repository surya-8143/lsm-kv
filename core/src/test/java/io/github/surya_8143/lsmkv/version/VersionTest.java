package io.github.surya_8143.lsmkv.version;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void levelZeroIsNewestFirstAndDeeperLevelsAreSortedByKey() {
        VersionEdit edit = new VersionEdit()
                .addFile(0, file(3, "a", "m"))
                .addFile(0, file(9, "c", "z"))
                .addFile(0, file(5, "b", "d"))
                .addFile(1, file(4, "p", "t"))
                .addFile(1, file(2, "a", "f"));
        Version v = Version.empty(7).apply(edit);

        assertThat(v.files(0)).extracting(FileMeta::number).containsExactly(9L, 5L, 3L);
        assertThat(v.files(1)).extracting(FileMeta::number).containsExactly(2L, 4L);
        assertThat(v.totalFiles()).isEqualTo(5);
        assertThat(v.levelBytes(0)).isEqualTo(300);
    }

    @Test
    void applyingAnEditLeavesTheOriginalUnchanged() {
        Version before = Version.empty(7).apply(new VersionEdit().addFile(0, file(1, "a", "b")));
        Version after = before.apply(new VersionEdit().deleteFile(0, 1).addFile(1, file(2, "a", "b")));

        assertThat(before.files(0)).hasSize(1);
        assertThat(after.files(0)).isEmpty();
        assertThat(after.files(1)).extracting(FileMeta::number).containsExactly(2L);
    }

    @Test
    void rejectsDuplicatesAndDeletingMissingFiles() {
        Version v = Version.empty(7).apply(new VersionEdit().addFile(0, file(1, "a", "b")));
        assertThatThrownBy(() -> v.apply(new VersionEdit().addFile(1, file(1, "c", "d"))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already");
        assertThatThrownBy(() -> v.apply(new VersionEdit().deleteFile(0, 42)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("42");
        assertThatThrownBy(() -> v.apply(new VersionEdit().addFile(7, file(2, "a", "b"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static FileMeta file(long number, String smallest, String largest) {
        return new FileMeta(number, 100, utf8(smallest), utf8(largest), 10);
    }
}
