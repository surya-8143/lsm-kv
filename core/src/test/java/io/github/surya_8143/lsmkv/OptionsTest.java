package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.wal.SyncPolicy;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class OptionsTest {

    private static final int KIB = 1024;
    private static final int MIB = 1024 * KIB;

    @Test
    void defaultsMatchThePlan() {
        Options o = Options.defaults();
        assertThat(o.memtableSize()).isEqualTo(4 * MIB);
        assertThat(o.blockSize()).isEqualTo(4 * KIB);
        assertThat(o.blockRestartInterval()).isEqualTo(16);
        assertThat(o.targetFileSize()).isEqualTo(2 * MIB);
        assertThat(o.l0CompactionTrigger()).isEqualTo(4);
        assertThat(o.l0SlowdownTrigger()).isEqualTo(8);
        assertThat(o.l0StopTrigger()).isEqualTo(12);
        assertThat(o.level1MaxBytes()).isEqualTo(10 * MIB);
        assertThat(o.levelMultiplier()).isEqualTo(10);
        assertThat(o.maxLevels()).isEqualTo(7);
        assertThat(o.bloomBitsPerKey()).isEqualTo(10);
        assertThat(o.blockCacheBytes()).isEqualTo(64 * MIB);
        assertThat(o.maxKeySize()).isEqualTo(16 * KIB);
        assertThat(o.maxValueSize()).isEqualTo(4 * MIB);
        assertThat(o.paranoidChecks()).isTrue();
        assertThat(o.syncPolicy()).isEqualTo(SyncPolicy.EVERY_WRITE);
        assertThat(o.env()).isSameAs(NioEnv.INSTANCE);
    }

    @Test
    void forTestingShrinksSizesSoTestsExerciseFlushesAndLevels() {
        Options o = Options.forTesting();
        assertThat(o.memtableSize()).isEqualTo(4 * KIB);
        assertThat(o.blockSize()).isEqualTo(256);
        assertThat(o.blockRestartInterval()).isEqualTo(4);
        assertThat(o.targetFileSize()).isEqualTo(8 * KIB);
        assertThat(o.level1MaxBytes()).isEqualTo(32 * KIB);
        assertThat(o.blockCacheBytes()).isEqualTo(64 * KIB);
        assertThat(o.bloomBitsPerKey()).isEqualTo(10);
        assertThat(o.maxKeySize()).isEqualTo(16 * KIB);
        assertThat(o.maxValueSize()).isEqualTo(4 * MIB);
        assertThat(o.l0CompactionTrigger()).isEqualTo(4);
        assertThat(o.maxLevels()).isEqualTo(7);
        assertThat(o.syncPolicy()).isEqualTo(SyncPolicy.EVERY_WRITE);
    }

    @Test
    void syncPolicyAndEnvAreRequired() {
        assertThatThrownBy(() -> Options.builder().syncPolicy(null).build()).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> Options.builder().env(null).build()).isInstanceOf(NullPointerException.class);
    }

    @Test
    void builderOverridesSingleFields() {
        Options o = Options.builder().memtableSize(1234).bloomBitsPerKey(0).build();
        assertThat(o.memtableSize()).isEqualTo(1234);
        assertThat(o.bloomBitsPerKey()).isZero();
        assertThat(o.blockSize()).isEqualTo(Options.defaults().blockSize());
    }

    @Test
    void toBuilderRoundTrips() {
        assertThat(Options.forTesting().toBuilder().build()).isEqualTo(Options.forTesting());
        assertThat(Options.defaults().toBuilder().blockSize(512).build().blockSize()).isEqualTo(512);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidSettings")
    void rejectsInvalidSettings(String description, UnaryOperator<Options.Builder> change) {
        Options.Builder builder = change.apply(Options.builder());
        assertThatThrownBy(builder::build).isInstanceOf(IllegalArgumentException.class);
    }

    static Stream<Arguments> invalidSettings() {
        return Stream.of(
                invalid("memtableSize 0", b -> b.memtableSize(0)),
                invalid("blockSize 0", b -> b.blockSize(0)),
                invalid("blockRestartInterval 0", b -> b.blockRestartInterval(0)),
                invalid("targetFileSize 0", b -> b.targetFileSize(0)),
                invalid("l0CompactionTrigger 0", b -> b.l0CompactionTrigger(0)),
                invalid("slowdown below compaction trigger", b -> b.l0CompactionTrigger(5).l0SlowdownTrigger(4)),
                invalid("stop below slowdown trigger", b -> b.l0SlowdownTrigger(8).l0StopTrigger(7)),
                invalid("level1MaxBytes 0", b -> b.level1MaxBytes(0)),
                invalid("levelMultiplier 1", b -> b.levelMultiplier(1)),
                invalid("maxLevels 1", b -> b.maxLevels(1)),
                invalid("maxLevels 8", b -> b.maxLevels(8)),
                invalid("bloomBitsPerKey -1", b -> b.bloomBitsPerKey(-1)),
                invalid("bloomBitsPerKey 65", b -> b.bloomBitsPerKey(65)),
                invalid("blockCacheBytes -1", b -> b.blockCacheBytes(-1)),
                invalid("maxKeySize 0", b -> b.maxKeySize(0)),
                invalid("maxKeySize above 1 MiB", b -> b.maxKeySize(MIB + 1)),
                invalid("maxValueSize -1", b -> b.maxValueSize(-1)),
                invalid("maxValueSize above 32 MiB", b -> b.maxValueSize(32 * MIB + 1)));
    }

    private static Arguments invalid(String description, UnaryOperator<Options.Builder> change) {
        return Arguments.of(description, change);
    }
}
