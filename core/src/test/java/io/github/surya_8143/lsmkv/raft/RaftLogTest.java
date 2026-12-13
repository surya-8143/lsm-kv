package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.List;
import org.junit.jupiter.api.Test;

class RaftLogTest {

    private static LogEntry e(long index, long term) {
        return new LogEntry(index, term, Bytes.utf8("c" + index + "t" + term));
    }

    /** A log holding entries with the given terms at indexes 1, 2, ... */
    private static RaftLog logWithTerms(long... terms) {
        RaftLog log = new RaftLog();
        for (int i = 0; i < terms.length; i++) {
            log.append(e(i + 1, terms[i]));
        }
        return log;
    }

    @Test
    void anEmptyLogHoldsOnlyTheSentinel() {
        RaftLog log = new RaftLog();
        assertThat(log.lastIndex()).isZero();
        assertThat(log.lastTerm()).isZero();
        assertThat(log.term(0)).isZero();
        assertThat(log.unstableEntries()).isEmpty();
        assertThatThrownBy(() -> log.term(1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void appendsMustBeContiguousWithNonDecreasingTerms() {
        RaftLog log = logWithTerms(1, 1, 2);
        assertThat(log.lastIndex()).isEqualTo(3);
        assertThat(log.lastTerm()).isEqualTo(2);
        assertThat(log.term(2)).isEqualTo(1);
        assertThat(log.entry(3)).isEqualTo(e(3, 2));
        assertThatThrownBy(() -> log.append(e(5, 2))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.append(e(4, 1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.term(-1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void sliceStopsAtTheByteLimitButAlwaysReturnsOneEntry() {
        RaftLog log = logWithTerms(1, 1, 1, 1, 1);
        long one = e(1, 1).sizeInBytes();
        assertThat(log.slice(2, Long.MAX_VALUE)).containsExactly(e(2, 1), e(3, 1), e(4, 1), e(5, 1));
        assertThat(log.slice(2, 2 * one)).containsExactly(e(2, 1), e(3, 1));
        assertThat(log.slice(2, 1)).containsExactly(e(2, 1));
        assertThat(log.slice(6, 1)).isEmpty();
        assertThatThrownBy(() -> log.slice(0, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> log.slice(7, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(log.entries(2, 3)).containsExactly(e(2, 1), e(3, 1));
        assertThat(log.entries(4, 3)).isEmpty();
    }

    @Test
    void truncateFromDropsTheSuffixButNeverTheSentinel() {
        RaftLog log = logWithTerms(1, 1, 2, 2);
        log.truncateFrom(3);
        assertThat(log.lastIndex()).isEqualTo(2);
        log.truncateFrom(3);
        assertThat(log.lastIndex()).as("truncating past the end changes nothing").isEqualTo(2);
        assertThatThrownBy(() -> log.truncateFrom(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> log.truncateFrom(4)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void newEntriesAreUnstableUntilMarkedPersisted() {
        RaftLog log = logWithTerms(1, 1, 2);
        assertThat(log.unstableEntries()).extracting(LogEntry::index).containsExactly(1L, 2L, 3L);
        log.stableTo(2);
        assertThat(log.unstableEntries()).extracting(LogEntry::index).containsExactly(3L);
        assertThat(log.stableIndex()).isEqualTo(2);
        assertThat(log.pendingTruncate()).isZero();
        assertThatThrownBy(() -> log.stableTo(4)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void truncatingPersistedEntriesAsksStorageToTruncateFromTheLowestPoint() {
        RaftLog log = logWithTerms(1, 1, 1, 1, 1, 1);
        log.stableTo(6);
        log.truncateFrom(5);
        log.append(e(5, 2));
        log.truncateFrom(3);
        log.append(e(3, 3));
        assertThat(log.pendingTruncate()).isEqualTo(3);
        assertThat(log.stableIndex()).isEqualTo(2);
        assertThat(log.unstableEntries()).containsExactly(e(3, 3));
        log.stableTo(3);
        assertThat(log.pendingTruncate()).isZero();
        assertThat(log.unstableEntries()).isEmpty();
    }

    @Test
    void truncatingOnlyUnpersistedEntriesNeedsNoStorageTruncation() {
        RaftLog log = logWithTerms(1, 1, 1, 1);
        log.stableTo(2);
        log.truncateFrom(3);
        log.append(e(3, 2));
        assertThat(log.pendingTruncate()).isZero();
        assertThat(log.unstableEntries()).containsExactly(e(3, 2));
    }

    @Test
    void restoreTreatsEveryEntryAsPersistedAndValidatesThem() {
        RaftLog log = RaftLog.restore(List.of(e(1, 1), e(2, 3)));
        assertThat(log.lastIndex()).isEqualTo(2);
        assertThat(log.lastTerm()).isEqualTo(3);
        assertThat(log.unstableEntries()).isEmpty();
        assertThat(log.stableIndex()).isEqualTo(2);
        assertThatThrownBy(() -> RaftLog.restore(List.of(e(2, 1)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RaftLog.restore(List.of(e(1, 2), e(2, 1)))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void upToDateComparesLastTermThenLastIndex() {
        RaftLog log = logWithTerms(1, 2, 2);
        assertThat(log.isUpToDate(3, 1)).as("higher last term wins even with a shorter log").isTrue();
        assertThat(log.isUpToDate(2, 3)).as("same last term, same length").isTrue();
        assertThat(log.isUpToDate(2, 4)).isTrue();
        assertThat(log.isUpToDate(2, 2)).as("same last term, shorter").isFalse();
        assertThat(log.isUpToDate(1, 9)).as("lower last term loses even with a longer log").isFalse();
    }

    @Test
    void termBoundariesForConflictHints() {
        RaftLog log = logWithTerms(1, 1, 2, 2, 2, 4);
        assertThat(log.firstIndexOfTermAt(5)).isEqualTo(3);
        assertThat(log.firstIndexOfTermAt(2)).isEqualTo(1);
        assertThat(log.firstIndexOfTermAt(6)).isEqualTo(6);
        assertThat(log.lastIndexOfTerm(2)).isEqualTo(5);
        assertThat(log.lastIndexOfTerm(1)).isEqualTo(2);
        assertThat(log.lastIndexOfTerm(3)).as("a term the log doesn't have").isZero();
        assertThat(log.lastIndexOfTerm(4)).isEqualTo(6);
        assertThat(log.lastIndexOfTerm(5)).isZero();
        assertThat(log.matches(4, 2)).isTrue();
        assertThat(log.matches(4, 1)).isFalse();
        assertThat(log.matches(7, 4)).isFalse();
        assertThat(log.matches(0, 0)).isTrue();
    }
}
