package io.github.surya_8143.lsmkv.version;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.Options;
import io.github.surya_8143.lsmkv.Stats;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.memtable.Value;
import io.github.surya_8143.lsmkv.sstable.TableBuilder;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Reference counting of open tables, and of the versions that hold them. */
class TableHandleTest {

    @TempDir
    Path dir;

    @Test
    void theLastReleaseClosesTheReaderButKeepsALiveFile() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        TableHandle handle = tables.open(writeTable(1, "k"));
        assertThat(tables.openHandles()).isEqualTo(1);

        handle.ref();
        handle.ref();
        handle.unref();
        assertThat(tables.openHandles()).as("still referenced").isEqualTo(1);
        assertThat(handle.reader().get(utf8("k"))).isEqualTo(Value.put(utf8("v")));

        handle.unref();
        assertThat(tables.openHandles()).isZero();
        assertThat(handle.refCount()).isEqualTo(-1);
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).as("not obsolete, so kept").isTrue();
        assertThatThrownBy(handle::ref).isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
        assertThatThrownBy(handle::unref).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void anObsoleteFileIsDeletedOnlyWhenTheLastReferenceGoes() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        TableHandle handle = tables.open(writeTable(1, "k"));
        handle.ref();
        handle.ref();
        handle.markObsolete();

        handle.unref();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).as("a reader still holds it").isTrue();
        assertThat(handle.reader().get(utf8("k"))).isEqualTo(Value.put(utf8("v")));

        handle.unref();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).isFalse();
        assertThat(tables.openHandles()).isZero();
    }

    @Test
    void aPinnedVersionKeepsARemovedTableReadable() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, tables, true);
        versions.recover();
        versions.logAndApply(new VersionEdit().addFile(0, writeTable(1, "old")));

        Version pinned = versions.acquireCurrent();
        versions.logAndApply(new VersionEdit().deleteFile(0, 1).addFile(1, writeTable(2, "new")));

        assertThat(versions.current().files(0)).isEmpty();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).as("pinned by an old version").isTrue();
        assertThat(pinned.handles(0).getFirst().reader().get(utf8("old"))).isEqualTo(Value.put(utf8("v")));
        assertThat(tables.openHandles()).isEqualTo(2);

        pinned.unref();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).isFalse();
        assertThat(tables.openHandles()).isEqualTo(1);

        versions.close();
        assertThat(tables.openHandles()).isZero();
        assertThat(Files.exists(FileNames.tableFile(dir, 2))).as("live tables survive shutdown").isTrue();
    }

    @Test
    void aTrivialMoveKeepsTheOpenHandleAndTheFile() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, tables, true);
        versions.recover();
        FileMeta meta = writeTable(1, "k");
        versions.logAndApply(new VersionEdit().addFile(0, meta));
        TableHandle before = versions.current().handles(0).getFirst();

        versions.logAndApply(new VersionEdit().deleteFile(0, 1).addFile(1, meta));

        assertThat(versions.current().handles(1).getFirst()).as("the same open table").isSameAs(before);
        assertThat(before.isObsolete()).isFalse();
        assertThat(tables.openHandles()).isEqualTo(1);
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).isTrue();
        versions.close();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).as("still live: not deleted at shutdown").isTrue();
        assertThat(tables.openHandles()).isZero();
    }

    @Test
    void anEditThatFailsToOpenATableClosesTheOnesItOpened() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, tables, true);
        versions.recover();
        FileMeta missing = new FileMeta(9, 100, utf8("x"), utf8("y"), 1);

        assertThatThrownBy(() -> versions.logAndApply(
                new VersionEdit().addFile(0, writeTable(1, "k")).addFile(0, missing)))
                .isInstanceOf(IOException.class);

        assertThat(tables.openHandles()).isZero();
        assertThat(versions.current().totalFiles()).isZero();
        versions.close();
    }

    @Test
    void anEditRejectedByTheInvariantCheckClosesTheTablesItOpened() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, tables, true);
        versions.recover();
        FileMeta a = writeTable(1, "k");
        FileMeta b = writeTable(2, "k");

        assertThatThrownBy(() -> versions.logAndApply(new VersionEdit().addFile(1, a).addFile(1, b)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("overlap");

        assertThat(tables.openHandles()).isZero();
        assertThat(Files.exists(FileNames.manifest(dir))).as("nothing was persisted").isFalse();
        versions.close();
    }

    @Test
    void aSuperVersionReleasesItsVersionWithItsLastReference() throws IOException {
        TableCache tables = new TableCache(NioEnv.INSTANCE, dir, new Stats(), null);
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, tables, true);
        versions.recover();
        versions.logAndApply(new VersionEdit().addFile(0, writeTable(1, "k")));

        SuperVersion sv = new SuperVersion(null, null, versions.acquireCurrent());
        sv.ref();
        versions.logAndApply(new VersionEdit().deleteFile(0, 1));
        sv.unref();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).isTrue();
        sv.unref();
        assertThat(Files.exists(FileNames.tableFile(dir, 1))).isFalse();
        assertThatThrownBy(sv::ref).isInstanceOf(IllegalStateException.class);

        versions.close();
        assertThat(tables.openHandles()).isZero();
    }

    private FileMeta writeTable(long number, String key) throws IOException {
        TableBuilder builder = TableBuilder.create(NioEnv.INSTANCE, FileNames.tableFile(dir, number), number, Options.forTesting());
        builder.add(utf8(key), Value.put(utf8("v")));
        return builder.finish();
    }
}
