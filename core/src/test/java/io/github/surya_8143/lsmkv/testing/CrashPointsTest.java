package io.github.surya_8143.lsmkv.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.ChildJvm;
import io.github.surya_8143.lsmkv.testkit.CrashPointProbeMain;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Crash points halt the JVM, so each case runs {@link CrashPointProbeMain} in a child process. */
class CrashPointsTest {

    @Test
    void haltsAtTheNamedPointAfterSkippingTheRequestedHits() throws Exception {
        Result r = run(List.of("-Dlsmkv.crashpoint=probe", "-Dlsmkv.crashpoint.skip=2"));
        assertThat(r.exitCode).isEqualTo(CrashPoints.EXIT_CODE);
        assertThat(r.lines).containsExactly("before 0", "before 1", "before 2");
    }

    @Test
    void haltsAtTheFirstHitByDefault() throws Exception {
        Result r = run(List.of("-Dlsmkv.crashpoint=probe"));
        assertThat(r.exitCode).isEqualTo(CrashPoints.EXIT_CODE);
        assertThat(r.lines).containsExactly("before 0");
    }

    @Test
    void otherPointsAndNoPropertyDoNothing() throws Exception {
        for (List<String> options : List.of(List.<String>of(), List.of("-Dlsmkv.crashpoint=elsewhere"))) {
            Result r = run(options);
            assertThat(r.exitCode).as("options %s", options).isZero();
            assertThat(r.lines).as("options %s", options).endsWith("before 4", "finished");
        }
    }

    private record Result(int exitCode, List<String> lines) {}

    private static Result run(List<String> jvmOptions) throws IOException, InterruptedException {
        Process child = ChildJvm.start(jvmOptions, CrashPointProbeMain.class);
        String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertThat(child.waitFor(1, TimeUnit.MINUTES)).isTrue();
        return new Result(child.exitValue(), output.lines().filter(l -> !l.isBlank()).toList());
    }
}
