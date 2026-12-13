package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.List;
import org.junit.jupiter.api.Test;

class MemoryRaftStorageTest {

    private static LogEntry e(long index, long term) {
        return new LogEntry(index, term, Bytes.utf8("c" + index));
    }

    @Test
    void startsEmpty() {
        MemoryRaftStorage storage = new MemoryRaftStorage();
        assertThat(storage.hardState()).isEqualTo(HardState.EMPTY);
        assertThat(storage.entries()).isEmpty();
        assertThat(storage.lastIndex()).isZero();
    }

    @Test
    void savesEntriesTruncationsAndHardState() {
        MemoryRaftStorage storage = new MemoryRaftStorage();
        storage.save(new HardState(1, 2, 0), 0, List.of(e(1, 1), e(2, 1), e(3, 1)));
        storage.save(null, 2, List.of(e(2, 2)));
        storage.save(new HardState(2, HardState.NO_VOTE, 2), 0, List.of());
        assertThat(storage.entries()).containsExactly(e(1, 1), e(2, 2));
        assertThat(storage.hardState()).isEqualTo(new HardState(2, HardState.NO_VOTE, 2));
        assertThat(storage.saves()).isEqualTo(3);
    }

    @Test
    void rejectsWritesThatWouldCorruptTheLog() {
        MemoryRaftStorage storage = new MemoryRaftStorage();
        storage.save(null, 0, List.of(e(1, 1), e(2, 1)));
        assertThatThrownBy(() -> storage.save(null, 0, List.of(e(4, 1)))).as("gap").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> storage.save(null, 0, List.of(e(2, 1)))).as("overlap without truncation")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> storage.save(null, 4, List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> storage.save(new HardState(1, 1, 3), 0, List.of())).as("commit past the log")
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(storage.entries()).as("a rejected save changes nothing").containsExactly(e(1, 1), e(2, 1));
    }

    @Test
    void entriesIsACopy() {
        MemoryRaftStorage storage = new MemoryRaftStorage();
        storage.save(null, 0, List.of(e(1, 1)));
        List<LogEntry> copy = storage.entries();
        storage.save(null, 0, List.of(e(2, 1)));
        assertThat(copy).hasSize(1);
    }
}
