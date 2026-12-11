package io.github.surya_8143.lsmkv.version;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static io.github.surya_8143.lsmkv.version.VersionTest.file;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.testkit.ChildJvm;
import io.github.surya_8143.lsmkv.testkit.ManifestCrashMain;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.version.VersionEdit.LeveledFile;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ManifestTest {

    @TempDir
    Path dir;

    @Test
    void roundTripsTheWholeState() throws CorruptionException {
        byte[][] pointers = new byte[7][];
        pointers[1] = utf8("m");
        pointers[4] = utf8("zz");
        ManifestState state = new ManifestState(57, 41, 7, pointers, List.of(
                new LeveledFile(0, file(50, "a", "k")),
                new LeveledFile(0, file(52, "b", "c")),
                new LeveledFile(3, file(12, "q", "r"))));

        ManifestState decoded = Manifest.decode(Manifest.encode(state));

        assertThat(decoded).isEqualTo(state);
        assertThat(decoded.compactPointers()[0]).isNull();
        assertThat(decoded.compactPointers()[1]).isEqualTo(utf8("m"));
    }

    @Test
    void theEncodingIsOneFramedRecordStartingWithTheFormatVersion() throws CorruptionException {
        ManifestState state = new ManifestState(2, 1, 7, new byte[7][], List.of());
        byte[] payload = FramedRecord.decode(Manifest.encode(state));
        assertThat(payload).startsWith(0, 0, 0, 1);
    }

    @Test
    void everyByteFlipIsDetected() {
        ManifestState state = new ManifestState(9, 3, 7, new byte[7][], List.of(new LeveledFile(0, file(4, "a", "z"))));
        byte[] encoded = Manifest.encode(state);
        for (int i = 0; i < encoded.length; i++) {
            byte[] damaged = encoded.clone();
            damaged[i] ^= 1;
            assertThatThrownBy(() -> Manifest.decode(damaged)).as("flip at %d", i).isInstanceOf(CorruptionException.class);
        }
    }

    @Test
    void writeReplacesTheManifestAtomicallyAndReadReturnsIt() throws IOException {
        assertThat(Manifest.read(NioEnv.INSTANCE, dir)).isEmpty();
        ManifestState first = new ManifestState(3, 1, 7, new byte[7][], List.of(new LeveledFile(0, file(2, "a", "b"))));
        Manifest.write(NioEnv.INSTANCE, dir, first);
        ManifestState second = new ManifestState(5, 4, 7, new byte[7][], List.of(new LeveledFile(0, file(3, "c", "d"))));
        Manifest.write(NioEnv.INSTANCE, dir, second);

        assertThat(Manifest.read(NioEnv.INSTANCE, dir)).contains(second);
        assertThat(Files.exists(FileNames.manifestTmp(dir))).isFalse();
    }

    @Test
    void aCrashAfterWritingTheTempFileLeavesTheOldManifestInEffect() throws Exception {
        Process child = ChildJvm.start(List.of("-Dlsmkv.crashpoint=manifest.after-tmp-write", "-Dlsmkv.crashpoint.skip=1"),
                ManifestCrashMain.class, dir.toString());
        String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(child.waitFor(1, TimeUnit.MINUTES)).isTrue();
        assertThat(child.exitValue()).as("child output:%n%s", output).isEqualTo(CrashPoints.EXIT_CODE);

        assertThat(Files.exists(FileNames.manifestTmp(dir))).as("the new state reached only the temp file").isTrue();
        VersionSet versions = new VersionSet(NioEnv.INSTANCE, dir, 7, TableHandle::unopened, true);
        assertThat(versions.recover()).isTrue();
        assertThat(versions.current().files(0)).extracting(FileMeta::number).containsExactly(10L);
        assertThat(versions.logNumber()).isEqualTo(1);
        assertThat(Files.exists(FileNames.manifestTmp(dir))).as("recovery removes the leftover").isFalse();
    }
}
