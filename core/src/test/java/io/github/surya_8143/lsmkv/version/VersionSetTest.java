package io.github.surya_8143.lsmkv.version;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static io.github.surya_8143.lsmkv.version.VersionTest.file;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VersionSetTest {

    @TempDir
    Path dir;

    @Test
    void aNewDirectoryHasNothingToRecover() throws IOException {
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        assertThat(versions.recover()).isFalse();
        assertThat(versions.current().totalFiles()).isZero();
        assertThat(versions.logNumber()).isZero();
        assertThat(versions.newFileNumber()).isEqualTo(1);
        assertThat(versions.newFileNumber()).isEqualTo(2);
    }

    @Test
    void logAndApplyPersistsEverythingRecoveryNeeds() throws IOException {
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        versions.recover();
        long table = versions.newFileNumber();
        long log = versions.newFileNumber();
        versions.logAndApply(new VersionEdit().addFile(0, file(table, "a", "m")).setLogNumber(log));
        versions.logAndApply(new VersionEdit().setCompactPointer(1, utf8("k")));
        assertThat(Files.exists(FileNames.manifest(dir))).isTrue();

        VersionSet reopened = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        assertThat(reopened.recover()).isTrue();
        assertThat(reopened.current().files(0)).extracting(FileMeta::number).containsExactly(table);
        assertThat(reopened.logNumber()).isEqualTo(log);
        assertThat(reopened.compactPointer(1)).isEqualTo(utf8("k"));
        assertThat(reopened.newFileNumber()).as("never reuses a number").isGreaterThan(log);
    }

    @Test
    void markFileNumberUsedSkipsPastNumbersFoundOnDisk() throws IOException {
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        versions.recover();
        versions.markFileNumberUsed(41);
        assertThat(versions.newFileNumber()).isEqualTo(42);
        versions.markFileNumberUsed(5);
        assertThat(versions.newFileNumber()).isEqualTo(43);
    }

    @Test
    void aFailedEditChangesNothing() throws IOException {
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        versions.recover();
        versions.logAndApply(new VersionEdit().addFile(0, file(1, "a", "b")));
        assertThatThrownBy(() -> versions.logAndApply(new VersionEdit().deleteFile(0, 99)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(versions.current().files(0)).extracting(FileMeta::number).containsExactly(1L);
    }

    @Test
    void aStoreCreatedWithADifferentLevelCountIsRejected() throws IOException {
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        versions.recover();
        versions.logAndApply(new VersionEdit().setLogNumber(1));
        VersionSet other = new VersionSet(NioEnv.INSTANCE, dir, 5, TableHandle::unopened, true);
        assertThatThrownBy(other::recover).isInstanceOf(IOException.class).hasMessageContaining("7 levels");
    }
}
