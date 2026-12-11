package io.github.surya_8143.lsmkv;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Proves the build, the test runner and AssertJ are wired up, and that tests run on Java 25+. */
class SanityTest {

    @Test
    void runsOnJava25OrNewer() {
        assertThat(Runtime.version().feature()).isGreaterThanOrEqualTo(25);
    }
}
