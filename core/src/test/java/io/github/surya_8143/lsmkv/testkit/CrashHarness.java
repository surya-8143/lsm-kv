package io.github.surya_8143.lsmkv.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs {@link CrashWriterMain} in a child JVM, crashes it, and checks what survived.
 *
 * <p>A round either kills the child with {@link Process#destroyForcibly()} (SIGKILL on Linux,
 * {@code TerminateProcess} on Windows) 50-800 ms after it is ready, or starts it with a named crash
 * point that halts it at an exact place in the write path. Then the harness reopens the directory
 * in-process and checks:
 * <ul>
 *   <li>every acknowledged key holds exactly its deterministic value;</li>
 *   <li>the keys present are {@code key(0) .. key(n-1)} with no gaps, each with its correct value
 *       (the log is replayed in order, so a crash can only lose a suffix);</li>
 *   <li>nothing beyond the one write that may have been in flight exists: {@code n - 1 <= lastAck + 1}.</li>
 * </ul>
 * The next round continues writing at {@code n}.
 *
 * <p>A process crash leaves the OS page cache intact, so this proves the write path and recovery are
 * correct, but not that data was fsynced: see {@link FaultInjectionEnv} for power loss.
 */
public final class CrashHarness {

    /**
     * What one round did.
     *
     * @param crashPoint the crash point used, or {@code null} for a timed kill
     * @param exitCode the child's exit code
     * @param lastAck the highest acknowledged index, or {@code first - 1} if none
     * @param recovered the number of keys present after recovery; the next round's first index
     */
    public record Round(String crashPoint, int exitCode, long lastAck, long recovered) {}

    private CrashHarness() {}

    /** Runs one crash-and-verify round on {@code dir}, writing from index {@code first}. */
    public static Round run(Path dir, long first, SplittableRandom random, List<String> crashPoints)
            throws Exception {
        int choice = random.nextInt(crashPoints.size() + 1);
        String crashPoint = choice == 0 ? null : crashPoints.get(choice - 1);
        List<String> jvmOptions = new ArrayList<>();
        if (crashPoint != null) {
            jvmOptions.add("-Dlsmkv.crashpoint=" + crashPoint);
            jvmOptions.add("-Dlsmkv.crashpoint.skip=" + random.nextInt(300));
        }

        Process child = ChildJvm.start(jvmOptions, CrashWriterMain.class, dir.toString(), Long.toString(first));
        AtomicLong lastAck = new AtomicLong(first - 1);
        CountDownLatch ready = new CountDownLatch(1);
        StringBuffer otherOutput = new StringBuffer();
        Thread reader = Thread.ofPlatform().daemon().start(() -> {
            try (BufferedReader in = new BufferedReader(
                    new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
                for (String line; (line = in.readLine()) != null; ) {
                    if (line.equals("READY")) {
                        ready.countDown();
                    } else if (line.startsWith("ACK ")) {
                        lastAck.set(Long.parseLong(line.substring(4)));
                    } else {
                        otherOutput.append(line).append('\n');
                    }
                }
            } catch (Exception e) {
                otherOutput.append("output reader failed: ").append(e).append('\n');
            }
        });

        boolean started = ready.await(60, TimeUnit.SECONDS);
        if (!started) {
            child.destroyForcibly();
            throw new AssertionError("writer never became ready; output:\n" + otherOutput);
        }
        if (crashPoint == null) {
            Thread.sleep(50 + random.nextInt(751));
            child.destroyForcibly();
        }
        if (!child.waitFor(2, TimeUnit.MINUTES)) {
            child.destroyForcibly();
            throw new AssertionError("writer did not stop; output:\n" + otherOutput);
        }
        reader.join(TimeUnit.SECONDS.toMillis(30));
        int exitCode = child.exitValue();
        if (crashPoint != null) {
            assertThat(exitCode).as("writer should halt at %s; output:%n%s", crashPoint, otherOutput)
                    .isEqualTo(CrashPoints.EXIT_CODE);
        }

        long recovered = verify(dir, lastAck.get());
        return new Round(crashPoint, exitCode, lastAck.get(), recovered);
    }

    /** Reopens {@code dir} and checks the survival rules; returns the number of keys present. */
    public static long verify(Path dir, long lastAck) throws Exception {
        try (LsmStore store = LsmStore.open(dir, CrashWriterMain.OPTIONS)) {
            long expectedIndex = 0;
            try (KvIterator it = store.scan(null, null)) {
                while (it.hasNext()) {
                    KvEntry entry = it.next();
                    long index = CrashWriterMain.indexOf(entry.key());
                    assertThat(index).as("unexpected key %s", Bytes.describe(entry.key())).isEqualTo(expectedIndex);
                    assertThat(entry.value()).as("value of key %d", index).isEqualTo(CrashWriterMain.value(index));
                    expectedIndex++;
                }
            }
            long recovered = expectedIndex;
            assertThat(recovered - 1).as("every acknowledged write (up to %d) survives", lastAck)
                    .isGreaterThanOrEqualTo(lastAck);
            assertThat(recovered - 1).as("at most one unacknowledged write appears").isLessThanOrEqualTo(lastAck + 1);
            return recovered;
        }
    }
}
