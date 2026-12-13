package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.testkit.FaultInjectionEnv;
import io.github.surya_8143.lsmkv.util.Bytes;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileRaftStorageTest {

    @TempDir
    Path root;

    private Path dir() {
        return root.resolve("raft");
    }

    private Path logFile() {
        return dir().resolve("log");
    }

    private FileRaftStorage open() throws IOException {
        return FileRaftStorage.open(NioEnv.INSTANCE, dir());
    }

    private static LogEntry e(long index, long term) {
        return new LogEntry(index, term, Bytes.utf8("c" + index + "@" + term));
    }

    /** The on-disk record of one entry, written independently of the code under test. */
    private static byte[] frame(LogEntry e) {
        byte[] payload = new byte[16 + e.command().length];
        Coding.putU64(payload, 0, e.index());
        Coding.putU64(payload, 8, e.term());
        System.arraycopy(e.command(), 0, payload, 16, e.command().length);
        return FramedRecord.encode(payload);
    }

    private static byte[] frames(LogEntry... entries) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (LogEntry e : entries) {
            out.writeBytes(frame(e));
        }
        return out.toByteArray();
    }

    private static long recordBytes(List<LogEntry> entries) {
        return entries.stream().mapToLong(e -> FramedRecord.HEADER_BYTES + 16 + e.command().length).sum();
    }

    // ---------------------------------------------------------------- the basics

    @Test
    void aNewDirectoryIsCreatedAndStartsEmpty() throws IOException {
        try (FileRaftStorage s = open()) {
            assertThat(s.hardState()).isEqualTo(HardState.EMPTY);
            assertThat(s.entries()).isEmpty();
            assertThat(s.lastIndex()).isZero();
        }
        assertThat(dir()).isDirectory();
        assertThat(logFile()).exists();
    }

    @Test
    void everythingSavedIsThereAfterReopening() throws IOException {
        LogEntry big = new LogEntry(4, 2, new byte[200_000]);
        List<LogEntry> all = List.of(e(1, 1), LogEntry.noop(2, 1), e(3, 1), big, e(5, 2));
        try (FileRaftStorage s = open()) {
            s.save(new HardState(1, 2, 0), 0, all.subList(0, 3));
            s.save(new HardState(2, HardState.NO_VOTE, 2), 0, List.of(big));
            s.save(null, 0, List.of(e(5, 2)));
            assertThat(s.entries()).isEqualTo(all);
            assertThat(s.lastIndex()).isEqualTo(5);
        }
        try (FileRaftStorage s = open()) {
            assertThat(s.hardState()).isEqualTo(new HardState(2, HardState.NO_VOTE, 2));
            assertThat(s.entries()).isEqualTo(all);
            assertThat(s.lastIndex()).isEqualTo(5);
        }
        assertThat(Files.readAllBytes(logFile())).as("the documented format, one record per entry")
                .isEqualTo(frames(all.toArray(LogEntry[]::new)));
    }

    @Test
    void aTruncationCutsTheFileAtAnEntryBoundary() throws IOException {
        try (FileRaftStorage s = open()) {
            s.save(null, 0, List.of(e(1, 1), e(2, 1), e(3, 1), e(4, 1)));
            s.save(null, 3, List.of(e(3, 2)));
            assertThat(s.entries()).containsExactly(e(1, 1), e(2, 1), e(3, 2));
            assertThat(Files.size(logFile())).isEqualTo(recordBytes(s.entries()));

            s.save(null, 4, List.of(e(4, 2)));
            assertThat(s.entries()).as("truncating from the end + 1 removes nothing").hasSize(4);

            s.save(null, 1, List.of());
            assertThat(s.entries()).isEmpty();
            assertThat(Files.size(logFile())).isZero();
            s.save(null, 0, List.of(e(1, 3), e(2, 3)));
        }
        try (FileRaftStorage s = open()) {
            assertThat(s.entries()).containsExactly(e(1, 3), e(2, 3));
        }
    }

    @Test
    void savesThatWouldCorruptTheLogAreRejectedAndChangeNothing() throws IOException {
        try (FileRaftStorage s = open()) {
            s.save(new HardState(2, 1, 1), 0, List.of(e(1, 1), e(2, 2)));
            assertThatThrownBy(() -> s.save(null, 0, List.of(e(4, 2)))).as("gap").isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> s.save(null, 0, List.of(e(2, 2)))).as("overlap without truncation")
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> s.save(null, 0, List.of(e(3, 1)))).as("a lower term")
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> s.save(null, 4, List.of())).as("truncating past the end")
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> s.save(new HardState(2, 1, 3), 0, List.of())).as("commit past the log")
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> s.save(null, 1, List.of())).as("truncating below the saved commit")
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(s.entries()).containsExactly(e(1, 1), e(2, 2));
            assertThat(s.hardState()).isEqualTo(new HardState(2, 1, 1));
        }
        try (FileRaftStorage s = open()) {
            assertThat(s.entries()).containsExactly(e(1, 1), e(2, 2));
        }
    }

    @Test
    void aSecondOpenOfTheSameDirectoryFails() throws IOException {
        try (FileRaftStorage s = open()) {
            assertThatThrownBy(this::open).isInstanceOf(IOException.class).hasMessageContaining("locked");
        }
        open().close();
    }

    // ---------------------------------------------------------------- damage found when opening

    @Test
    void aTornLastRecordIsCutOffWhenOpening() throws IOException {
        try (FileRaftStorage s = open()) {
            s.save(new HardState(1, 1, 2), 0, List.of(e(1, 1), e(2, 1), e(3, 1)));
        }
        byte[] torn = frame(e(4, 1));
        Files.write(logFile(), java.util.Arrays.copyOf(torn, torn.length - 3), StandardOpenOption.APPEND);

        try (FileRaftStorage s = open()) {
            assertThat(s.entries()).containsExactly(e(1, 1), e(2, 1), e(3, 1));
            assertThat(Files.size(logFile())).as("the tail is cut off on disk").isEqualTo(recordBytes(s.entries()));
            s.save(null, 0, List.of(e(4, 1)));
        }
        try (FileRaftStorage s = open()) {
            assertThat(s.entries()).containsExactly(e(1, 1), e(2, 1), e(3, 1), e(4, 1));
        }
    }

    @Test
    void damageFollowedByValidRecordsIsCorruption() throws IOException {
        try (FileRaftStorage s = open()) {
            s.save(null, 0, List.of(e(1, 1), e(2, 1), e(3, 1)));
        }
        byte[] bytes = Files.readAllBytes(logFile());
        bytes[FramedRecord.HEADER_BYTES + 3] ^= 0x10;
        Files.write(logFile(), bytes);
        assertThatThrownBy(this::open).isInstanceOf(CorruptionException.class).hasMessageContaining("log");
    }

    @Test
    void entriesOutOfOrderOnDiskAreCorruption() throws IOException {
        Files.createDirectories(dir());
        Files.write(logFile(), frames(e(1, 1), e(3, 1)));
        assertThatThrownBy(this::open).isInstanceOf(CorruptionException.class).hasMessageContaining("index 3");

        Files.write(logFile(), frames(e(1, 2), e(2, 1)));
        assertThatThrownBy(this::open).isInstanceOf(CorruptionException.class).hasMessageContaining("term 1");
    }

    @Test
    void aDamagedHardStateIsCorruptionAndALeftoverTmpFileIsIgnored() throws IOException {
        try (FileRaftStorage s = open()) {
            s.save(new HardState(3, 1, 1), 0, List.of(e(1, 3)));
        }
        Files.write(dir().resolve("hardstate.tmp"), new byte[] {1, 2, 3});
        try (FileRaftStorage s = open()) {
            assertThat(s.hardState()).isEqualTo(new HardState(3, 1, 1));
        }
        assertThat(dir().resolve("hardstate.tmp")).doesNotExist();

        byte[] bytes = Files.readAllBytes(dir().resolve("hardstate"));
        bytes[bytes.length - 1] ^= 1;
        Files.write(dir().resolve("hardstate"), bytes);
        assertThatThrownBy(this::open).isInstanceOf(CorruptionException.class).hasMessageContaining("hardstate");
    }

    @Test
    void aCommitPastTheLogIsCorruption() throws IOException {
        try (FileRaftStorage s = open()) {
            s.save(new HardState(1, 1, 2), 0, List.of(e(1, 1), e(2, 1)));
        }
        Files.write(logFile(), frames(e(1, 1)));
        assertThatThrownBy(this::open).isInstanceOf(CorruptionException.class).hasMessageContaining("commit 2");
    }

    // ---------------------------------------------------------------- failures and power loss

    @Test
    void aFailedSaveStopsTheStorageUntilItIsReopened() throws IOException {
        FaultInjectionEnv env = new FaultInjectionEnv(true);
        try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
            s.save(new HardState(1, 1, 1), 0, List.of(e(1, 1)));
            env.failAfterBytes(10);
            assertThatThrownBy(() -> s.save(null, 0, List.of(e(2, 1)))).isInstanceOf(UncheckedIOException.class);
            env.heal();
            assertThatThrownBy(() -> s.save(null, 0, List.of(e(2, 1))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("failed");
        }
        try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
            assertThat(s.entries()).containsExactly(e(1, 1));
            s.save(null, 0, List.of(e(2, 1)));
        }
    }

    @Test
    void entriesSavedWithoutAHardStateSurviveAPowerLoss() throws IOException {
        FaultInjectionEnv env = new FaultInjectionEnv(true);
        try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
            s.save(null, 0, List.of(e(1, 1), e(2, 1)));
            env.simulatePowerLoss();
        }
        try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
            assertThat(s.entries()).as("the log's creation was made durable").containsExactly(e(1, 1), e(2, 1));
        }
    }

    @Test
    void aHardStateIsSyncedBeforeItsRenameTakesEffect() throws IOException {
        FaultInjectionEnv env = new FaultInjectionEnv(true);
        try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
            s.save(new HardState(1, 1, 0), 0, List.of(e(1, 1)));
            env.cutPowerAfterRenameTo("hardstate");
            assertThatThrownBy(() -> s.save(new HardState(2, 3, 1), 0, List.of()))
                    .as("the power went before the directory sync").isInstanceOf(UncheckedIOException.class);
        }
        try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
            assertThat(s.hardState()).isEqualTo(new HardState(2, 3, 1));
        }
    }

    /** One call to {@link FileRaftStorage#save}. */
    private record Save(HardState hardState, long truncateFrom, List<LogEntry> entries) {
        void applyTo(List<LogEntry> log) {
            if (truncateFrom != 0) {
                log.subList((int) truncateFrom - 1, log.size()).clear();
            }
            log.addAll(entries);
        }
    }

    /** A save the core could ask for: never truncating committed entries, terms never decreasing. */
    private static Save randomSave(SplittableRandom random, List<LogEntry> log, HardState hs) {
        long truncateFrom = 0;
        if (log.size() > hs.commit() && random.nextInt(5) == 0) {
            truncateFrom = hs.commit() + 1 + random.nextInt((int) (log.size() - hs.commit()));
        }
        long end = truncateFrom == 0 ? log.size() : truncateFrom - 1;
        long term = Math.max(1, end == 0 ? 0 : log.get((int) end - 1).term());
        List<LogEntry> entries = new ArrayList<>();
        for (int i = random.nextInt(6); i > 0; i--) {
            if (random.nextInt(3) == 0) {
                term++;
            }
            byte[] command = new byte[random.nextInt(300)];
            random.nextBytes(command);
            entries.add(new LogEntry(++end, term, command));
        }
        HardState next = null;
        if (random.nextBoolean()) {
            long newTerm = Math.max(hs.term(), term) + random.nextInt(2);
            long commit = hs.commit() + random.nextInt((int) (end - hs.commit() + 1));
            next = new HardState(newTerm, random.nextInt(5) - 1, commit);
        }
        return new Save(next, truncateFrom, entries);
    }

    @Test
    void everyAcknowledgedSaveSurvivesPowerLoss() throws IOException {
        long seed = new SplittableRandom().nextLong();
        SplittableRandom random = new SplittableRandom(seed);
        FaultInjectionEnv env = new FaultInjectionEnv(true);
        List<LogEntry> expected = List.of();
        List<LogEntry> mayFollow = List.of();
        HardState savedHs = HardState.EMPTY;
        int interrupted = 0;
        int unacknowledgedKept = 0;
        for (int round = 0; round < 300; round++) {
            String where = "seed %d, round %d".formatted(seed, round);
            try (FileRaftStorage s = FileRaftStorage.open(env, dir())) {
                List<LogEntry> got = s.entries();
                assertThat(got.size()).as(where).isBetween(expected.size(), expected.size() + mayFollow.size());
                List<LogEntry> want = new ArrayList<>(expected);
                want.addAll(mayFollow.subList(0, got.size() - expected.size()));
                assertThat(got).as(where).isEqualTo(want);
                assertThat(s.hardState()).as(where).isEqualTo(savedHs);
                unacknowledgedKept += got.size() - expected.size();

                List<LogEntry> log = new ArrayList<>(got);
                HardState hs = savedHs;
                for (int k = random.nextInt(4); k > 0; k--) {
                    Save save = randomSave(random, log, hs);
                    s.save(save.hardState(), save.truncateFrom(), save.entries());
                    save.applyTo(log);
                    hs = save.hardState() != null ? save.hardState() : hs;
                }
                Save last = randomSave(random, log, hs);
                env.failAfterBytes(random.nextInt(400));
                boolean acknowledged;
                try {
                    s.save(last.hardState(), last.truncateFrom(), last.entries());
                    acknowledged = true;
                } catch (UncheckedIOException e) {
                    acknowledged = false;
                    interrupted++;
                }
                env.heal();
                if (acknowledged) {
                    last.applyTo(log);
                    hs = last.hardState() != null ? last.hardState() : hs;
                    mayFollow = List.of();
                } else {
                    new Save(null, last.truncateFrom(), List.of()).applyTo(log);
                    mayFollow = last.entries();
                }
                expected = List.copyOf(log);
                savedHs = hs;
                env.simulatePowerLoss(random);
            }
        }
        assertThat(interrupted).as("seed %d: saves cut by the power loss", seed).isGreaterThan(50);
        assertThat(unacknowledgedKept).as("seed %d: unacknowledged entries that happened to survive", seed).isPositive();
    }
}
