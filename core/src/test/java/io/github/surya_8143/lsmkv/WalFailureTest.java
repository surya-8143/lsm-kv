package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** After the log fails, writes must stop (the log's state is unknown) while reads keep working. */
class WalFailureTest {

    @TempDir
    Path dir;

    private final FaultInjectionEnv env = new FaultInjectionEnv(true);
    private final Options options = Options.forTesting().toBuilder().env(env).build();

    @Test
    void aFailedAppendDisablesWritesButNotReads() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        store.put(utf8("before"), utf8("1"));

        env.failAfterBytes(5);
        assertThatThrownBy(() -> store.put(utf8("doomed"), utf8("2")))
                .isInstanceOf(IOException.class).hasMessageContaining("injected write failure");
        env.heal();
        assertThatThrownBy(() -> store.put(utf8("after"), utf8("3")))
                .isInstanceOf(IOException.class).hasMessageContaining("writes are disabled");
        assertThatThrownBy(store::syncWal).isInstanceOf(IOException.class);

        assertThat(store.get(utf8("before"))).isEqualTo(utf8("1"));
        assertThat(store.get(utf8("doomed"))).as("never applied to the memtable").isNull();
        store.close();

        // The partial record is a torn tail; recovery drops it and keeps everything acknowledged.
        try (LsmStore reopened = LsmStore.open(dir, options)) {
            assertThat(reopened.get(utf8("before"))).isEqualTo(utf8("1"));
            assertThat(reopened.get(utf8("doomed"))).isNull();
            reopened.put(utf8("after"), utf8("3"));
        }
    }

    @Test
    void aFailedSyncDisablesWritesAndTheUnsyncedWriteIsNotAcknowledged() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        store.put(utf8("before"), utf8("1"));

        env.failSyncs(true);
        assertThatThrownBy(() -> store.put(utf8("unsynced"), utf8("2")))
                .isInstanceOf(IOException.class).hasMessageContaining("injected sync failure");
        env.heal();
        assertThatThrownBy(() -> store.put(utf8("after"), utf8("3")))
                .isInstanceOf(IOException.class).hasMessageContaining("writes are disabled");
        assertThat(store.get(utf8("unsynced"))).isNull();

        // Power is lost before anyone retries: only the synced write survives.
        env.simulatePowerLoss();
        try {
            store.close();
        } catch (IOException expected) {
            // Dead handles.
        }
        try (LsmStore reopened = LsmStore.open(dir, options)) {
            assertThat(reopened.get(utf8("before"))).isEqualTo(utf8("1"));
            assertThat(reopened.get(utf8("unsynced"))).isNull();
        }
    }
}
