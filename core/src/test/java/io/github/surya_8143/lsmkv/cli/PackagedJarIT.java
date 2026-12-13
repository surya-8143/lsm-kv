package io.github.surya_8143.lsmkv.cli;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.testkit.ChildJvm;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import redis.clients.jedis.Jedis;

/**
 * Runs the jar Maven just packaged, the way the README tells people to: {@code java -jar}. Failsafe
 * passes the jar's path and the project version (see core/pom.xml).
 */
class PackagedJarIT {

    private static final Pattern READY = Pattern.compile("lsm-kv serving .* on [^ ]+:(\\d+) .*");

    @TempDir
    Path dir;

    @Test
    void theJarRunsTheServerAndReportsTheProjectVersion() throws Exception {
        Path jar = Path.of(System.getProperty("lsmkv.jar"));
        String version = System.getProperty("lsmkv.version");
        assertThat(jar).as("packaged jar").isRegularFile();
        assertThat(version).isNotBlank();

        Process child = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m", "-jar",
                        jar.toString(), "server", "--dir", dir.resolve("db").toString(), "--port", "0")
                .redirectErrorStream(true)
                .start();
        try {
            BufferedReader out = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8));
            int port = awaitReady(out);
            Thread.ofPlatform().daemon().start(() -> out.lines().forEach(line -> { }));
            try (Jedis jedis = new Jedis("127.0.0.1", port, 10_000)) {
                assertThat(jedis.set("k", "v")).isEqualTo("OK");
                assertThat(jedis.get("k")).isEqualTo("v");
                assertThat(jedis.info("server").lines()).contains("lsmkv_version:" + version);
            }
        } finally {
            ChildJvm.kill(child);
            child.waitFor(30, TimeUnit.SECONDS);
        }
        try (var files = Files.list(dir.resolve("db"))) {
            assertThat(files.toList()).as("files the server wrote").isNotEmpty();
        }
    }

    private static int awaitReady(BufferedReader out) throws Exception {
        List<String> seen = new ArrayList<>();
        for (String line; (line = out.readLine()) != null; ) {
            Matcher m = READY.matcher(line);
            if (m.matches()) {
                return Integer.parseInt(m.group(1));
            }
            seen.add(line);
        }
        throw new AssertionError("the server exited before it was ready; it printed " + seen);
    }
}
