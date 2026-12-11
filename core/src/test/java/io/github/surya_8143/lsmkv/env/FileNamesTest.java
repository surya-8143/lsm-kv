package io.github.surya_8143.lsmkv.env;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.env.FileNames.FileType;
import io.github.surya_8143.lsmkv.env.FileNames.ParsedName;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class FileNamesTest {

    @Test
    void formatsNumberedFilesWithSixDigits() {
        Path dir = Path.of("db");
        assertThat(FileNames.logFile(dir, 41)).isEqualTo(dir.resolve("000041.log"));
        assertThat(FileNames.tableFile(dir, 7)).isEqualTo(dir.resolve("000007.sst"));
        assertThat(FileNames.logFile(dir, 1_234_567)).isEqualTo(dir.resolve("1234567.log"));
        assertThat(FileNames.manifest(dir)).isEqualTo(dir.resolve("MANIFEST"));
        assertThat(FileNames.manifestTmp(dir)).isEqualTo(dir.resolve("MANIFEST.tmp"));
        assertThat(FileNames.lock(dir)).isEqualTo(dir.resolve("LOCK"));
    }

    @Test
    void parsesKnownNames() {
        assertThat(FileNames.parse("000041.log")).contains(new ParsedName(FileType.LOG, 41));
        assertThat(FileNames.parse("1234567.log")).contains(new ParsedName(FileType.LOG, 1_234_567));
        assertThat(FileNames.parse("000007.sst")).contains(new ParsedName(FileType.TABLE, 7));
        assertThat(FileNames.parse("MANIFEST")).contains(new ParsedName(FileType.MANIFEST, 0));
        assertThat(FileNames.parse("MANIFEST.tmp")).contains(new ParsedName(FileType.MANIFEST_TMP, 0));
        assertThat(FileNames.parse("LOCK")).contains(new ParsedName(FileType.LOCK, 0));
    }

    @Test
    void ignoresUnknownNames() {
        assertThat(FileNames.parse("notes.txt")).isEmpty();
        assertThat(FileNames.parse(".log")).isEmpty();
        assertThat(FileNames.parse("12a.log")).isEmpty();
        assertThat(FileNames.parse("000041.log.bak")).isEmpty();
        assertThat(FileNames.parse("99999999999999999999.log")).as("overflows a long").isEmpty();
    }
}
