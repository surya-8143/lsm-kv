package io.github.surya_8143.lsmkv.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.util.Coding;
import io.github.surya_8143.lsmkv.util.FramedRecord;
import io.github.surya_8143.lsmkv.wal.LogReader.Stop;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LogTest {

    @TempDir
    Path dir;

    private List<byte[]> records;
    private byte[] log;
    private int lastRecordStart;

    @BeforeEach
    void writeLog() throws IOException {
        SplittableRandom random = new SplittableRandom(99);
        records = new ArrayList<>();
        for (int size : new int[] {0, 1, 37, 300, 5_000}) {
            byte[] r = new byte[size];
            random.nextBytes(r);
            records.add(r);
        }
        Path file = dir.resolve("000001.log");
        try (LogWriter writer = new LogWriter(NioEnv.INSTANCE.newWritableFile(file))) {
            for (byte[] r : records) {
                if (r == records.getLast()) {
                    lastRecordStart = (int) writer.size();
                }
                writer.addRecord(r);
            }
            writer.sync();
            assertThat(writer.size()).isEqualTo(Files.size(file));
        }
        log = Files.readAllBytes(file);
    }

    @Test
    void readsBackEveryRecord() throws IOException {
        LogReader reader = LogReader.open(NioEnv.INSTANCE, dir.resolve("000001.log"), true);
        assertThat(readAll(reader)).containsExactlyElementsOf(records);
        assertThat(reader.stopReason()).isEqualTo(Stop.END_OF_FILE);
        assertThat(reader.lastGoodOffset()).isEqualTo(log.length);
        assertThat(reader.next()).as("stays stopped").isNull();
    }

    @Test
    void anEmptyLogHasNoRecords() throws CorruptionException {
        LogReader reader = new LogReader(new byte[0], "empty", true);
        assertThat(reader.next()).isNull();
        assertThat(reader.stopReason()).isEqualTo(Stop.END_OF_FILE);
        assertThat(reader.lastGoodOffset()).isZero();
    }

    @Test
    void cuttingTheLastRecordAnywhereKeepsExactlyTheEarlierRecords() throws CorruptionException {
        List<byte[]> earlier = records.subList(0, records.size() - 1);
        for (int cut = lastRecordStart; cut < log.length; cut++) {
            LogReader reader = new LogReader(Arrays.copyOf(log, cut), "cut", true);
            assertThat(readAll(reader)).as("cut at %d", cut).containsExactlyElementsOf(earlier);
            assertThat(reader.lastGoodOffset()).isEqualTo(lastRecordStart);
            Stop expected = cut == lastRecordStart ? Stop.END_OF_FILE
                    : cut - lastRecordStart < FramedRecord.HEADER_BYTES ? Stop.TRUNCATED_HEADER
                    : Stop.TRUNCATED_RECORD;
            assertThat(reader.stopReason()).as("cut at %d", cut).isEqualTo(expected);
        }
    }

    @Test
    void aFlippedByteNeverYieldsWrongData() throws CorruptionException {
        for (int offset = 0; offset < log.length; offset++) {
            byte[] damaged = log.clone();
            damaged[offset] ^= (byte) 0xFF;
            int damagedRecord = recordIndexAt(offset);
            boolean lastRecord = damagedRecord == records.size() - 1;
            List<byte[]> intact = records.subList(0, damagedRecord);

            // Lenient: lose only the damaged record. Damage at the very end looks like a torn tail.
            List<byte[]> allButDamaged = new ArrayList<>(records);
            allButDamaged.remove(damagedRecord);
            LogReader lenient = new LogReader(damaged, "flip", false);
            assertThat(readAll(lenient)).as("flip at %d", offset).containsExactlyElementsOf(allButDamaged);
            if (lastRecord) {
                assertThat(lenient.stopReason()).isNotEqualTo(Stop.END_OF_FILE);
                assertThat(lenient.skippedBytes()).isZero();
            } else {
                assertThat(lenient.stopReason()).isEqualTo(Stop.END_OF_FILE);
                assertThat(lenient.skippedBytes()).isEqualTo(FramedRecord.HEADER_BYTES + records.get(damagedRecord).length);
            }

            // Paranoid: damage followed by valid records is corruption, not a torn tail.
            LogReader paranoid = new LogReader(damaged, "flip", true);
            List<byte[]> read = new ArrayList<>();
            if (!lastRecord) {
                assertThatThrownBy(() -> {
                    for (byte[] r; (r = paranoid.next()) != null; ) {
                        read.add(r);
                    }
                }).as("flip at %d", offset).isInstanceOf(CorruptionException.class);
            } else {
                read.addAll(readAll(paranoid));
            }
            assertThat(read).as("flip at %d", offset).containsExactlyElementsOf(intact);
        }
    }

    @Test
    void aZeroFilledTailIsTornNotCorrupt() throws CorruptionException {
        // A crash can leave a file extended with zeros that were never written.
        byte[] withZeros = Arrays.copyOf(log, log.length + 4096);
        LogReader reader = new LogReader(withZeros, "zeros", true);
        assertThat(readAll(reader)).containsExactlyElementsOf(records);
        assertThat(reader.stopReason()).isEqualTo(Stop.BAD_CHECKSUM);
        assertThat(reader.lastGoodOffset()).isEqualTo(log.length);
    }

    @Test
    void anImpossibleLengthIsReported() throws CorruptionException {
        byte[] header = new byte[FramedRecord.HEADER_BYTES];
        Coding.putU32(header, 4, -1);
        LogReader reader = new LogReader(header, "huge", true);
        assertThat(reader.next()).isNull();
        assertThat(reader.stopReason()).isEqualTo(Stop.BAD_LENGTH);
    }

    @Test
    void corruptionMessagesNameTheLogAndOffsets() {
        byte[] damaged = log.clone();
        damaged[2] ^= 1;
        LogReader reader = new LogReader(damaged, "000007.log", true);
        assertThatThrownBy(reader::next)
                .isInstanceOf(CorruptionException.class)
                .hasMessageContaining("000007.log")
                .hasMessageContaining("offset 0");
    }

    private int recordIndexAt(int offset) {
        int start = 0;
        for (int i = 0; i < records.size(); i++) {
            int end = start + FramedRecord.HEADER_BYTES + records.get(i).length;
            if (offset < end) {
                return i;
            }
            start = end;
        }
        throw new IllegalArgumentException("offset past the log");
    }

    private static List<byte[]> readAll(LogReader reader) throws CorruptionException {
        List<byte[]> out = new ArrayList<>();
        for (byte[] r; (r = reader.next()) != null; ) {
            out.add(r);
        }
        return out;
    }
}
