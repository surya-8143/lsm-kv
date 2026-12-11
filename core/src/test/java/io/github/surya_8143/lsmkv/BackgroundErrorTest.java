package io.github.surya_8143.lsmkv;

import static io.github.surya_8143.lsmkv.BackgroundFlushTest.key;
import static io.github.surya_8143.lsmkv.BackgroundFlushTest.value;
import static io.github.surya_8143.lsmkv.util.Bytes.utf8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.testkit.TableGateEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A failure in background work disables writes but not reads, and nothing acknowledged is lost. */
class BackgroundErrorTest {

    @TempDir
    Path dir;

    private final TableGateEnv env = new TableGateEnv();
    private final Options options = Options.forTesting().toBuilder().env(env).syncPolicy(SyncPolicy.EVERY_WRITE).build();

    @Test
    void aFailedFlushDisablesWritesWhileReadsAndCloseKeepWorking() throws IOException {
        LsmStore store = LsmStore.open(dir, options);
        env.failTables(true);
        int acknowledged = 0;
        IOException failure = null;
        while (failure == null && acknowledged < 10_000) {
            try {
                store.put(key(acknowledged), value(acknowledged));
                acknowledged++;
            } catch (IOException e) {
                failure = e;
            }
        }
        assertThat(failure).as("a write fails once the background flush has failed")
                .hasMessageContaining("injected table write failure");
        assertThat(acknowledged).as("the failure came from the first flush").isLessThan(100);
        assertThat(store.stats().backgroundError()).contains("injected table write failure");
        assertThatThrownBy(() -> store.put(utf8("later"), utf8("x")))
                .isInstanceOf(IOException.class).hasMessageContaining("disabled");
        assertThatThrownBy(() -> store.delete(key(0))).isInstanceOf(IOException.class);
        assertThatThrownBy(store::flushForTesting).isInstanceOf(IOException.class);

        for (int i = 0; i < acknowledged; i++) {
            assertThat(store.get(key(i))).as("key %d", i).isEqualTo(value(i));
        }
        try (KvIterator it = store.scan(null, null)) {
            int count = 0;
            while (it.hasNext()) {
                it.next();
                count++;
            }
            assertThat(count).isEqualTo(acknowledged);
        }
        store.close();
        assertThat(store.openTablesForTesting()).isZero();

        env.failTables(false);
        try (LsmStore reopened = LsmStore.open(dir, options)) {
            for (int i = 0; i < acknowledged; i++) {
                assertThat(reopened.get(key(i))).as("key %d after reopen", i).isEqualTo(value(i));
            }
            assertThat(reopened.get(utf8("later"))).isNull();
            reopened.put(utf8("later"), utf8("x"));
            assertThat(reopened.get(utf8("later"))).isEqualTo(utf8("x"));
        }
    }
}
