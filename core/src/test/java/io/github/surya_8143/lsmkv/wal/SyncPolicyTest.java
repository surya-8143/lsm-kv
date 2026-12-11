package io.github.surya_8143.lsmkv.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class SyncPolicyTest {

    @Test
    void constantsAndFactory() {
        assertThat(SyncPolicy.EVERY_WRITE).isInstanceOf(SyncPolicy.EveryWrite.class);
        assertThat(SyncPolicy.NONE).isInstanceOf(SyncPolicy.None.class);
        assertThat(SyncPolicy.periodic(Duration.ofSeconds(1)))
                .isEqualTo(new SyncPolicy.Periodic(Duration.ofSeconds(1)));
    }

    @Test
    void onlyEveryWriteSyncsEachWrite() {
        assertThat(SyncPolicy.EVERY_WRITE.syncsEveryWrite()).isTrue();
        assertThat(SyncPolicy.NONE.syncsEveryWrite()).isFalse();
        assertThat(SyncPolicy.periodic(Duration.ofMillis(5)).syncsEveryWrite()).isFalse();
    }

    @Test
    void periodicNeedsAPositiveInterval() {
        assertThatThrownBy(() -> SyncPolicy.periodic(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SyncPolicy.periodic(Duration.ofMillis(-1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SyncPolicy.periodic(null)).isInstanceOf(NullPointerException.class);
    }
}
