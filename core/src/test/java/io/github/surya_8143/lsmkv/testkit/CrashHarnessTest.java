package io.github.surya_8143.lsmkv.testkit;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.LsmStore;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The crash verifier must reject every way a store could break the survival rules. */
class CrashHarnessTest {

    @TempDir
    Path dir;

    @Test
    void acceptsAPrefixCoveringEveryAcknowledgedWrite() throws Exception {
        writeKeys(10);
        assertThat(CrashHarness.verify(dir, 9)).isEqualTo(10);
        assertThat(CrashHarness.verify(dir, 8)).as("one in-flight write may survive").isEqualTo(10);
    }

    @Test
    void rejectsALostAcknowledgedWrite() throws Exception {
        writeKeys(10);
        assertThatThrownBy(() -> CrashHarness.verify(dir, 10))
                .isInstanceOf(AssertionError.class).hasMessageContaining("every acknowledged write");
    }

    @Test
    void rejectsMoreThanOneUnacknowledgedWrite() throws Exception {
        writeKeys(10);
        assertThatThrownBy(() -> CrashHarness.verify(dir, 7))
                .isInstanceOf(AssertionError.class).hasMessageContaining("at most one unacknowledged");
    }

    @Test
    void rejectsAWrongValue() throws Exception {
        writeKeys(10);
        try (LsmStore store = LsmStore.open(dir, CrashWriterMain.OPTIONS)) {
            store.put(CrashWriterMain.key(3), utf8("wrong"));
        }
        assertThatThrownBy(() -> CrashHarness.verify(dir, 9))
                .isInstanceOf(AssertionError.class).hasMessageContaining("value of key 3");
    }

    @Test
    void rejectsAGapAndAPhantomKey() throws Exception {
        writeKeys(10);
        try (LsmStore store = LsmStore.open(dir, CrashWriterMain.OPTIONS)) {
            store.delete(CrashWriterMain.key(4));
        }
        assertThatThrownBy(() -> CrashHarness.verify(dir, 3)).isInstanceOf(AssertionError.class);

        try (LsmStore store = LsmStore.open(dir, CrashWriterMain.OPTIONS)) {
            store.put(CrashWriterMain.key(4), CrashWriterMain.value(4));
            store.put(utf8("phantom"), utf8("x"));
        }
        assertThatThrownBy(() -> CrashHarness.verify(dir, 9))
                .isInstanceOf(AssertionError.class).hasMessageContaining("unexpected key \"phantom\"");
    }

    private void writeKeys(int count) throws IOException {
        try (LsmStore store = LsmStore.open(dir, CrashWriterMain.OPTIONS)) {
            for (int i = 0; i < count; i++) {
                store.put(CrashWriterMain.key(i), CrashWriterMain.value(i));
            }
        }
    }
}
