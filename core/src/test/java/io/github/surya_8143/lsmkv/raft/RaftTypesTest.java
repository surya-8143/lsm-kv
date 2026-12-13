package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RaftTypesTest {

    @Test
    void entriesCompareByContents() {
        LogEntry a = new LogEntry(3, 2, Bytes.utf8("set k v"));
        assertThat(a).isEqualTo(new LogEntry(3, 2, Bytes.utf8("set k v")));
        assertThat(a).hasSameHashCodeAs(new LogEntry(3, 2, Bytes.utf8("set k v")));
        assertThat(a).isNotEqualTo(new LogEntry(3, 2, Bytes.utf8("set k w")));
        assertThat(a).isNotEqualTo(new LogEntry(3, 1, Bytes.utf8("set k v")));
        assertThat(a.toString()).contains("3", "2", "\"set k v\"");
    }

    @Test
    void anEmptyCommandIsTheNoOp() {
        assertThat(LogEntry.noop(4, 2).isNoop()).isTrue();
        assertThat(new LogEntry(4, 2, Bytes.utf8("x")).isNoop()).isFalse();
        assertThat(LogEntry.SENTINEL).isEqualTo(new LogEntry(0, 0, Bytes.EMPTY));
    }

    @Test
    void entriesRejectImpossibleValues() {
        assertThatThrownBy(() -> new LogEntry(-1, 0, Bytes.EMPTY)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LogEntry(1, -1, Bytes.EMPTY)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LogEntry(1, 0, Bytes.EMPTY)).as("only the sentinel has term 0")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LogEntry(1, 1, null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void sizeCountsTheCommandAndAFixedHeader() {
        assertThat(new LogEntry(1, 1, new byte[100]).sizeInBytes()).isEqualTo(100 + LogEntry.HEADER_BYTES);
    }

    @Test
    void hardStateValidatesAndHasAnEmptyStart() {
        assertThat(HardState.EMPTY).isEqualTo(new HardState(0, HardState.NO_VOTE, 0));
        assertThatThrownBy(() -> new HardState(-1, HardState.NO_VOTE, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HardState(1, -2, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HardState(1, 1, -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void appendEntriesCopiesItsEntries() {
        List<LogEntry> entries = new ArrayList<>(List.of(new LogEntry(1, 1, Bytes.utf8("a"))));
        var message = new RaftMessage.AppendEntries(1, 1, 2, 0, 0, entries, 0, 0);
        entries.add(new LogEntry(2, 1, Bytes.utf8("b")));
        assertThat(message.entries()).hasSize(1);
        assertThatThrownBy(() -> message.entries().add(LogEntry.SENTINEL)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void messagesExposeTermAndEndpoints() {
        RaftMessage m = new RaftMessage.RequestVote(5, 1, 3, 10, 4, false);
        assertThat(m.term()).isEqualTo(5);
        assertThat(m.from()).isEqualTo(1);
        assertThat(m.to()).isEqualTo(3);
    }
}
