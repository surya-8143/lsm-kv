package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.surya_8143.lsmkv.raft.RaftCore.Role;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntries;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntriesResp;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVote;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVoteResp;
import io.github.surya_8143.lsmkv.testkit.SimCluster;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Raft's classic situations, steered by hand on a fault-free {@link SimCluster} (which still checks
 * every safety property after each step).
 */
class RaftScenarioTest {

    private static final long SEED = 7;

    private static SimCluster cluster(int size) {
        return new SimCluster(size, SEED, true, 1 << 20);
    }

    private static boolean isVote(RaftMessage m) {
        return m instanceof RequestVote || m instanceof RequestVoteResp;
    }

    private static Integer[] allBut(int size, int... excluded) {
        List<Integer> out = new ArrayList<>();
        for (int id = 1; id <= size; id++) {
            int candidate = id;
            if (IntStream.of(excluded).noneMatch(x -> x == candidate)) {
                out.add(id);
            }
        }
        return out.toArray(Integer[]::new);
    }

    private static List<String> appliedCommands(SimCluster c, int id) {
        return c.node(id).applied().stream().filter(e -> !e.isNoop()).map(e -> Bytes.string(e.command())).toList();
    }

    /** Storage holding entries with the given terms; the same (index, term) always gets the same command. */
    private static MemoryRaftStorage storage(HardState hs, long... terms) {
        MemoryRaftStorage s = new MemoryRaftStorage();
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 0; i < terms.length; i++) {
            entries.add(new LogEntry(i + 1, terms[i], Bytes.utf8((i + 1) + "@" + terms[i])));
        }
        s.save(hs, 0, entries);
        return s;
    }

    private static long[] terms(long first, int firstCount, long second, int secondCount) {
        long[] t = new long[firstCount + secondCount];
        for (int i = 0; i < t.length; i++) {
            t[i] = i < firstCount ? first : second;
        }
        return t;
    }

    // ---------------------------------------------------------------- elections

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    void exactlyOneLeaderIsElected(int size) {
        SimCluster c = cluster(size);
        int leader = c.awaitLeader(100);
        RaftCore l = c.node(leader).core();
        for (int id = 1; id <= size; id++) {
            RaftCore n = c.node(id).core();
            assertThat(n.term()).isEqualTo(l.term());
            if (id != leader) {
                assertThat(n.role()).isEqualTo(Role.FOLLOWER);
                assertThat(n.leader()).isEqualTo(leader);
            }
        }
        c.awaitConvergence(20);
        assertThat(c.node(leader).core().commit()).as("the leader's no-op commits").isEqualTo(l.lastIndex()).isPositive();
    }

    @Test
    void aNewLeaderIsElectedAfterACrashAndTheOldOneCatchesUp() {
        SimCluster c = cluster(3);
        int first = c.awaitLeader(100);
        c.propose(first, "a");
        c.deliverAll();
        assertThat(c.acknowledgedCount()).isEqualTo(1);
        long oldTerm = c.node(first).core().term();

        c.crash(first);
        int second = c.awaitLeader(100);
        assertThat(second).isNotEqualTo(first);
        assertThat(c.node(second).core().term()).isGreaterThan(oldTerm);
        c.propose(second, "b");

        c.restart(first);
        c.awaitConvergence(100);
        for (int id = 1; id <= 3; id++) {
            assertThat(appliedCommands(c, id)).containsExactly("a", "b");
        }
    }

    @Test
    void aNodeWithAStaleLogCannotWin() {
        SimCluster c = cluster(3);
        int leader = c.awaitLeader(100);
        int stale = leader % 3 + 1;
        int other = 6 - leader - stale;
        c.partition(stale);
        c.propose(leader, "a");
        c.propose(leader, "b");
        c.deliverAll();
        assertThat(c.acknowledgedCount()).as("committed by the leader and %d", other).isEqualTo(2);
        long termBefore = c.node(leader).core().term();

        // A power cut: everyone goes down, the leader stays down. Restarting also forgets the leader, so
        // no lease makes the up-to-date node ignore the stale one: it has to refuse it on the logs.
        c.crash(leader);
        c.crash(other);
        c.crash(stale);
        c.restart(other);
        c.restart(stale);
        c.heal();
        c.campaign(stale);
        assertThat(c.delivered()).as("the up-to-date node refused the stale one").anyMatch(m ->
                m instanceof RequestVoteResp r && r.from() == other && r.to() == stale && !r.granted());
        assertThat(c.node(stale).core().role()).isNotEqualTo(Role.LEADER);

        int winner = c.awaitLeader(300, stale, other);
        assertThat(winner).isEqualTo(other);
        assertThat(c.leadersByTerm()).as("leaders after the crash")
                .allSatisfy((term, id) -> assertThat(term <= termBefore || id != stale).isTrue());
        c.propose(winner, "c");
        c.deliverAll();
        assertThat(appliedCommands(c, winner)).containsExactly("a", "b", "c");
    }

    // ---------------------------------------------------------------- partitions

    @Test
    void aMinorityPartitionCannotCommitAndAHealedPartitionConverges() {
        SimCluster c = cluster(5);
        int old = c.awaitLeader(100);
        int buddy = old % 5 + 1;
        c.partition(old, buddy);
        long lost = c.propose(old, "lost");
        c.deliverAll();
        assertThat(c.node(old).core().commit()).as("two of five nodes can't commit").isLessThan(lost);
        assertThat(c.node(buddy).core().lastIndex()).as("but the entry was replicated").isGreaterThanOrEqualTo(lost);

        int fresh = c.awaitLeader(200, allBut(5, old, buddy));
        long kept = c.propose(fresh, "kept");
        c.deliverAll();
        assertThat(c.node(fresh).core().commit()).isGreaterThanOrEqualTo(kept);
        assertThat(c.node(old).core().role()).as("never told, never ticked").isEqualTo(Role.LEADER);

        c.heal();
        c.awaitConvergence(200);
        for (int id = 1; id <= 5; id++) {
            assertThat(appliedCommands(c, id)).as("node %d", id).containsExactly("kept");
        }
    }

    @Test
    void aStaleLeaderStepsDownOnItsOwn() {
        SimCluster c = cluster(3);
        int old = c.awaitLeader(100);
        long term = c.node(old).core().term();
        c.partition(old);
        int ticks = 0;
        while (c.node(old).core().role() == Role.LEADER) {
            c.tick(old);
            assertThat(++ticks).as("check-quorum steps down within two election timeouts").isLessThanOrEqualTo(20);
        }
        assertThat(c.node(old).core().term()).as("no message told it; it noticed the silence").isEqualTo(term);

        int fresh = c.awaitLeader(200, allBut(3, old));
        c.heal();
        c.awaitConvergence(100);
        assertThat(c.node(old).core().role()).isEqualTo(Role.FOLLOWER);
        assertThat(c.node(old).core().leader()).isEqualTo(fresh);
        assertThat(c.node(old).core().term()).isGreaterThan(term);
    }

    // ---------------------------------------------------------------- replication

    @Test
    void laggingFollowersCatchUpInOneRoundTripUsingTheConflictHints() {
        // Nodes 1-3 hold 3 entries of term 1, then 20 of term 3. Node 4 diverged: 40 entries of term 2,
        // which no leader since has. Node 5 is simply short. A follower stepping back one entry per
        // rejection would need 20 round trips; the hints need one each.
        long[] leaderLog = terms(1, 3, 3, 20);
        SimCluster c = new SimCluster(SEED, false, 1 << 20, List.of(
                storage(new HardState(3, RaftCore.NONE, 3), leaderLog),
                storage(new HardState(3, RaftCore.NONE, 3), leaderLog),
                storage(new HardState(3, RaftCore.NONE, 3), leaderLog),
                storage(new HardState(2, RaftCore.NONE, 3), terms(1, 3, 2, 40)),
                storage(new HardState(1, RaftCore.NONE, 3), 1, 1, 1)));
        c.campaign(1);
        assertThat(c.node(1).core().role()).isEqualTo(Role.LEADER);

        Map<Integer, Long> rejections = new java.util.HashMap<>();
        for (RaftMessage m : c.delivered()) {
            if (m instanceof AppendEntriesResp r && !r.success()) {
                rejections.merge(r.from(), 1L, Long::sum);
            }
        }
        assertThat(rejections).containsExactlyInAnyOrderEntriesOf(Map.of(4, 1L, 5, 1L));
        assertThat(c.delivered()).filteredOn(m -> m instanceof AppendEntriesResp r && r.from() == 4 && !r.success())
                .singleElement().satisfies(m -> {
                    AppendEntriesResp r = (AppendEntriesResp) m;
                    assertThat(r.conflictTerm()).isEqualTo(2);
                    assertThat(r.conflictIndex()).isEqualTo(4);
                });
        c.awaitConvergence(50);
        assertThat(c.node(4).storage().entries()).isEqualTo(c.node(1).storage().entries());
    }

    /**
     * The Raft paper's Figure 8: why a leader may not commit an entry from an earlier term just because
     * it knows a majority stores it. Leading term 4, S1 hears from S2 and S3 that they hold (2, term 2):
     * three of five. Had it committed that, S5 could still win term 5 (its last term, 3, beats 2) and
     * overwrite it. Raft commits by counting only entries of the leader's own term, so (2, 2) is never
     * committed, and S5 overwriting it is safe. (With the term check removed, the simulator's committed
     * check fails here as well as the assertion on S1's commit.)
     */
    @Test
    void figure8AnOldTermsEntryIsNotCommittedByCountingReplicas() {
        SimCluster c = new SimCluster(SEED, false, 1, List.of(
                storage(new HardState(2, 1, 1), 1, 2),   // S1 led term 2 and wrote (2, 2)
                storage(new HardState(2, 1, 1), 1, 2),   // S2 got it
                storage(new HardState(3, 5, 1), 1),      // S3 and S4 voted for S5 in term 3
                storage(new HardState(3, 5, 1), 1),
                storage(new HardState(3, 5, 1), 1, 3))); // S5 led term 3 and wrote (2, 3)
        c.crash(5);
        c.partition(4);

        // (c) S1 is elected for term 4 by S2 and S3 (S3 refuses term 3: it voted for S5 there).
        electByVotesAlone(c, 1);
        assertThat(c.node(1).core().term()).isEqualTo(4);
        // S2 takes S1's first append, which carries S1's no-op (3, 4). S3's log is shorter: it rejects
        // that, then takes (2, 2) alone (messages hold one entry here), and the no-op after it is lost.
        c.deliverWhere(m -> m instanceof AppendEntries && m.to() == 2);
        c.deliverWhere(m -> m instanceof AppendEntriesResp && m.from() == 2);
        for (int round = 0; round < 2; round++) {
            c.deliverWhere(m -> m instanceof AppendEntries && m.to() == 3);
            c.deliverWhere(m -> m instanceof AppendEntriesResp && m.from() == 3);
        }
        assertThat(c.dropWhere(m -> m instanceof AppendEntries a && a.to() == 3 && !a.entries().isEmpty()
                && a.entries().getFirst().index() == 3)).isEqualTo(1);
        for (int s = 1; s <= 3; s++) {
            assertThat(c.node(s).core().entry(2).term()).as("S%d holds (2, 2)", s).isEqualTo(2);
        }
        assertThat(c.delivered()).as("S1 heard it from S2 and S3")
                .filteredOn(m -> m instanceof AppendEntriesResp r && r.success() && r.matchIndex() >= 2)
                .extracting(RaftMessage::from).containsExactlyInAnyOrder(2, 3);
        assertThat(c.node(1).core().commit()).as("on a majority, but not from term 4: not committed").isEqualTo(1);

        // (d) S1 crashes, and its messages still in flight are lost. S3 restarts too, which makes it forget
        // S1 at once (a running S3 would ignore S5 until S1's lease ran out, racing its own election
        // timer). S5 comes back and S4 rejoins. S5 loses term 4 (S3 voted for S1 there) and wins term 5
        // with S3 and S4; S2, whose log ends in term 4, would refuse it.
        c.crash(1);
        c.dropWhere(m -> true);
        c.crash(3);
        c.restart(3);
        c.restart(5);
        c.heal();
        electByVotesAlone(c, 5);
        assertThat(c.node(5).core().term()).isEqualTo(5);
        c.deliverAll();
        for (int s = 2; s <= 5; s++) {
            assertThat(c.node(s).core().entry(2).term()).as("S%d now holds (2, 3)", s).isEqualTo(3);
        }

        c.restart(1);
        c.awaitConvergence(100);
        for (int s = 1; s <= 5; s++) {
            assertThat(c.node(s).applied().get(1).term()).as("what S%d applied at 2", s).isEqualTo(3);
        }
    }

    /** Ticks node {@code id} alone, delivering only vote traffic, until it leads. */
    private static void electByVotesAlone(SimCluster c, int id) {
        for (int i = 0; c.node(id).core().role() != Role.LEADER; i++) {
            assertThat(i).as("ticks for node %d to win", id).isLessThan(200);
            c.tick(id);
            c.deliverWhere(RaftScenarioTest::isVote);
            c.deliverWhere(RaftScenarioTest::isVote);
        }
    }

    // ---------------------------------------------------------------- one node, and reads

    @Test
    void aSingleNodeCommitsAndReadsAlone() {
        SimCluster c = cluster(1);
        assertThat(c.awaitLeader(30)).isEqualTo(1);
        long index = c.propose(1, "solo");
        assertThat(c.node(1).core().commit()).isEqualTo(index);
        assertThat(appliedCommands(c, 1)).containsExactly("solo");
        assertThat(c.readIndex(1, 9)).isTrue();
        assertThat(c.node(1).readStates()).containsExactly(new ReadState(9, index));

        c.crash(1);
        c.restart(1);
        assertThat(appliedCommands(c, 1)).as("replayed from storage on restart").containsExactly("solo");
        assertThat(c.awaitLeader(30)).isEqualTo(1);
    }

    @Test
    void readIndexCoversEveryAcknowledgedWriteAndADeposedLeaderAnswersNothing() {
        SimCluster c = cluster(3);
        int leader = c.awaitLeader(100);
        long w1 = c.propose(leader, "w1");
        c.deliverAll();
        assertThat(c.acknowledgedCount()).isEqualTo(1);
        assertThat(c.readIndex(leader, 100)).isTrue();
        c.deliverAll();
        assertThat(c.node(leader).readStates()).singleElement()
                .satisfies(rs -> assertThat(rs.index()).isGreaterThanOrEqualTo(w1));

        // Cut the leader off; the others elect a new one, which acknowledges a write the old one never sees.
        c.partition(leader);
        int fresh = c.awaitLeader(200, allBut(3, leader));
        long w2 = c.propose(fresh, "w2");
        c.deliverAll();
        assertThat(c.acknowledgedCount()).isEqualTo(2);

        // The old leader still thinks it leads, but no majority confirms it: it must not answer, or the
        // read would miss w2.
        assertThat(c.node(leader).core().role()).isEqualTo(Role.LEADER);
        assertThat(c.readIndex(leader, 101)).isTrue();
        c.tick(leader);
        c.tick(leader);
        c.deliverAll();
        assertThat(c.node(leader).readStates()).extracting(ReadState::ctx).doesNotContain(101L);

        assertThat(c.readIndex(fresh, 102)).isTrue();
        c.deliverAll();
        assertThat(c.node(fresh).readStates()).filteredOn(rs -> rs.ctx() == 102).singleElement()
                .satisfies(rs -> assertThat(rs.index()).isGreaterThanOrEqualTo(w2));
    }
}
