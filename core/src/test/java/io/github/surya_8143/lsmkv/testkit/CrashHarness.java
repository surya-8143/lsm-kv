package io.github.surya_8143.lsmkv.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.KvEntry;
import io.github.surya_8143.lsmkv.KvIterator;
import io.github.surya_8143.lsmkv.LsmStore;
import io.github.surya_8143.lsmkv.env.FileNames;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.testing.CrashPoints;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.version.Manifest;
import io.github.surya_8143.lsmkv.version.ManifestState;
import io.github.surya_8143.lsmkv.version.VersionEdit;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs {@link CrashWriterMain} in a child JVM, crashes it, and checks what survived.
 *
 * <p>A round either kills the child with {@link Process#destroyForcibly()} (SIGKILL on Linux,
 * {@code TerminateProcess} on Windows) 50-800 ms after it is ready, or starts it with a named crash
 * point that halts it at an exact place in the write path. A MANIFEST crash point may also fire
 * during the child's own recovery, before it acknowledges anything; that tests that an interrupted
 * recovery can itself be recovered. Then the harness reopens the directory in-process and checks:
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

    /**
     * Runs one crash-and-verify round on {@code dir}, writing from index {@code first}: a timed kill
     * or one of {@code crashPoints}, chosen at random.
     */
    public static Round run(Path dir, long first, SplittableRandom random, List<String> crashPoints)
            throws Exception {
        int choice = random.nextInt(crashPoints.size() + 1);
        String crashPoint = choice == 0 ? null : crashPoints.get(choice - 1);
        return run(dir, first, crashPoint, random.nextInt(crashPoint != null && crashPoint.startsWith("wal.") ? 300 : 5),
                50 + random.nextInt(751));
    }

    /**
     * Runs one round with a given crash point ({@code null} for a kill after {@code killDelayMs}),
     * letting the point pass {@code skip} times first.
     */
    public static Round run(Path dir, long first, String crashPoint, int skip, long killDelayMs) throws Exception {
        List<String> jvmOptions = new ArrayList<>();
        if (crashPoint != null) {
            jvmOptions.add("-Dlsmkv.crashpoint=" + crashPoint);
            jvmOptions.add("-Dlsmkv.crashpoint.skip=" + skip);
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

        // Wait for READY, or for the child to die first: recovery itself writes a MANIFEST, so a
        // MANIFEST crash point can fire during open. That is a legitimate crash, with nothing ACKed.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!ready.await(50, TimeUnit.MILLISECONDS) && child.isAlive()) {
            if (System.nanoTime() > deadline) {
                child.destroyForcibly();
                throw new AssertionError("writer never became ready; output:\n" + otherOutput);
            }
        }
        boolean diedDuringRecovery = ready.getCount() > 0;
        if (diedDuringRecovery && (crashPoint == null || child.waitFor(10, TimeUnit.SECONDS)
                && child.exitValue() != CrashPoints.EXIT_CODE)) {
            throw new AssertionError("writer died before becoming ready; output:\n" + otherOutput);
        }
        if (crashPoint == null) {
            Thread.sleep(killDelayMs);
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

    /**
     * Checks the files of a closed store: the MANIFEST exists, every table it lists exists, no table
     * outside it remains, and no {@code MANIFEST.tmp} is left over.
     */
    public static void checkFiles(Path dir) throws Exception {
        assertThat(Files.exists(FileNames.manifestTmp(dir))).as("MANIFEST.tmp left behind").isFalse();
        ManifestState manifest = Manifest.read(NioEnv.INSTANCE, dir).orElseThrow(() -> new AssertionError("no MANIFEST"));
        Set<Long> listed = new HashSet<>();
        for (VersionEdit.LeveledFile f : manifest.files()) {
            listed.add(f.file().number());
            assertThat(Files.exists(FileNames.tableFile(dir, f.file().number())))
                    .as("table %d named in the MANIFEST", f.file().number()).isTrue();
        }
        try (Stream<Path> files = Files.list(dir)) {
            for (Path p : files.toList()) {
                FileNames.parse(p.getFileName().toString())
                        .filter(n -> n.type() == FileNames.FileType.TABLE)
                        .ifPresent(n -> assertThat(listed).as("orphan table %s", p.getFileName()).contains(n.number()));
            }
        }
    }
}
