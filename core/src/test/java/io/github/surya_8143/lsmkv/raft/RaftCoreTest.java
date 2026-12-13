package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.raft.RaftCore.Role;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntries;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntriesResp;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVote;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVoteResp;
import io.github.surya_8143.lsmkv.util.Bytes;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** One node at a time, driven message by message. Whole clusters are in RaftScenarioTest and RaftSimulationTest. */
class RaftCoreTest {

    private static final long SEED = 42;
    private static final List<LogEntry> NONE = List.of();

    // ---------------------------------------------------------------- helpers

    /** A node {@code id} of a cluster 1..n with fresh or given storage. */
    private static final class Node {
        final MemoryRaftStorage storage;
        final RaftCore core;

        Node(int id, int n, boolean preVote, MemoryRaftStorage storage, long seed) {
            this(RaftCore.Config.of(id, IntStream.rangeClosed(1, n).boxed().toList()).withPreVote(preVote), storage, seed);
        }

        Node(RaftCore.Config config, MemoryRaftStorage storage, long seed) {
            this.storage = storage;
            this.core = new RaftCore(config, storage, new SplittableRandom(seed));
        }

        Node(int id, int n, boolean preVote) {
            this(id, n, preVote, new MemoryRaftStorage(), SEED);
        }

        /** Handles one Ready like a runtime: persist, then hand back the rest. */
        Ready drain() {
            Ready rd = core.ready();
            storage.save(rd.hardState(), rd.truncateFrom(), rd.entries());
            core.advance(rd);
            return rd;
        }

        List<RaftMessage> step(RaftMessage m) {
            core.step(m);
            return drain().messages();
        }

        /** Ticks until the role changes; returns how many ticks it took. */
        int tickUntilRoleChanges(int max) {
            Role before = core.role();
            for (int i = 1; i <= max; i++) {
                core.tick();
                if (core.role() != before) {
                    return i;
                }
            }
            throw new AssertionError("role stayed " + before + " for " + max + " ticks");
        }

        List<RaftMessage> tick(int n) {
            List<RaftMessage> out = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                core.tick();
                out.addAll(drain().messages());
            }
            return out;
        }
    }

    /** Storage holding entries with the given terms at indexes 1, 2, ..., and a hard state. */
    private static MemoryRaftStorage storage(HardState hs, long... terms) {
        MemoryRaftStorage s = new MemoryRaftStorage();
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 0; i < terms.length; i++) {
            entries.add(e(i + 1, terms[i]));
        }
        s.save(hs, 0, entries);
        return s;
    }

    private static LogEntry e(long index, long term) {
        return new LogEntry(index, term, Bytes.utf8("c" + index + "t" + term));
    }

    /** Node 1 of 3 (pre-vote off), elected leader with node 2's vote; its first Ready drained. */
    private static Node leaderOfThree(MemoryRaftStorage storage) {
        Node n = new Node(1, 3, false, storage, SEED);
        n.tickUntilRoleChanges(20);
        n.drain();
        long term = n.core.term();
        n.core.step(new RequestVoteResp(term, 2, 1, true, false));
        assertThat(n.core.role()).isEqualTo(Role.LEADER);
        return n;
    }

    private static AppendEntries heartbeat(long term, int from, int to, long prevIndex, long prevTerm, long commit) {
        return new AppendEntries(term, from, to, prevIndex, prevTerm, NONE, commit, 0);
    }

    @SuppressWarnings("unchecked")
    private static <T extends RaftMessage> List<T> only(List<RaftMessage> messages, Class<T> type) {
        assertThat(messages).allMatch(type::isInstance);
        return (List<T>) (List<?>) messages;
    }

    // ---------------------------------------------------------------- elections

    @Test
    void electionTimeoutsAreRandomizedBetweenTenAndTwentyTicks() {
        Set<Integer> seen = new HashSet<>();
        for (long seed = 0; seed < 50; seed++) {
            Node n = new Node(1, 3, false, new MemoryRaftStorage(), seed);
            int ticks = n.tickUntilRoleChanges(30);
            assertThat(ticks).isBetween(10, 19);
            seen.add(ticks);
        }
        assertThat(seen).as("distinct timeouts over 50 seeds").hasSizeGreaterThan(5);
    }

    @Test
    void aCandidateVotesForItselfInANewTermAndAsksEveryPeer() {
        Node n = new Node(1, 3, false);
        n.tickUntilRoleChanges(20);
        Ready rd = n.drain();
        assertThat(n.core.role()).isEqualTo(Role.CANDIDATE);
        assertThat(rd.hardState()).as("term and vote are persisted before the requests leave")
                .isEqualTo(new HardState(1, 1, 0));
        assertThat(rd.messages()).containsExactly(
                new RequestVote(1, 1, 2, 0, 0, false), new RequestVote(1, 1, 3, 0, 0, false));
    }

    @Test
    void aPreCandidateKeepsItsTermUntilAMajorityWouldVoteForIt() {
        Node n = new Node(1, 3, true);
        n.tickUntilRoleChanges(20);
        Ready rd = n.drain();
        assertThat(n.core.role()).isEqualTo(Role.PRE_CANDIDATE);
        assertThat(n.core.term()).isZero();
        assertThat(rd.hardState()).as("a pre-vote persists nothing").isNull();
        assertThat(rd.messages()).containsExactly(
                new RequestVote(1, 1, 2, 0, 0, true), new RequestVote(1, 1, 3, 0, 0, true));

        List<RaftMessage> out = n.step(new RequestVoteResp(1, 2, 1, true, true));
        assertThat(n.core.role()).isEqualTo(Role.CANDIDATE);
        assertThat(n.core.term()).isEqualTo(1);
        assertThat(out).containsExactly(new RequestVote(1, 1, 2, 0, 0, false), new RequestVote(1, 1, 3, 0, 0, false));
    }

    @Test
    void rejectionsFromAMajorityEndTheCampaign() {
        Node n = new Node(1, 3, false);
        n.tickUntilRoleChanges(20);
        n.drain();
        n.step(new RequestVoteResp(1, 2, 1, false, false));
        assertThat(n.core.role()).isEqualTo(Role.CANDIDATE);
        n.step(new RequestVoteResp(1, 3, 1, false, false));
        assertThat(n.core.role()).isEqualTo(Role.FOLLOWER);
        assertThat(n.core.term()).isEqualTo(1);

        Node pre = new Node(1, 3, true);
        pre.tickUntilRoleChanges(20);
        pre.drain();
        pre.step(new RequestVoteResp(0, 2, 1, false, true));
        pre.step(new RequestVoteResp(0, 3, 1, false, true));
        assertThat(pre.core.role()).isEqualTo(Role.FOLLOWER);
        assertThat(pre.core.term()).isZero();
    }

    @Test
    void aSingleNodeElectsItselfAndCommitsAtOnce() {
        Node n = new Node(1, 1, true);
        n.tickUntilRoleChanges(20);
        assertThat(n.core.role()).isEqualTo(Role.LEADER);
        Ready rd = n.drain();
        assertThat(rd.entries()).containsExactly(LogEntry.noop(1, 1));
        assertThat(rd.committedEntries()).containsExactly(LogEntry.noop(1, 1));
        assertThat(rd.hardState()).isEqualTo(new HardState(1, 1, 1));
        assertThat(rd.messages()).isEmpty();

        assertThat(n.core.propose(Bytes.utf8("x"))).isEqualTo(2);
        rd = n.drain();
        assertThat(rd.entries()).containsExactly(new LogEntry(2, 1, Bytes.utf8("x")));
        assertThat(rd.committedEntries()).containsExactly(new LogEntry(2, 1, Bytes.utf8("x")));

        n.core.readIndex(7);
        assertThat(n.drain().readStates()).containsExactly(new ReadState(7, 2));
    }

    @Test
    void aHigherTermTurnsAnyRoleIntoAFollowerWithoutAVote() {
        Node n = new Node(1, 3, false);
        n.tickUntilRoleChanges(20);
        n.drain();
        List<RaftMessage> out = n.step(heartbeat(5, 2, 1, 0, 0, 0));
        assertThat(n.core.role()).isEqualTo(Role.FOLLOWER);
        assertThat(n.core.term()).isEqualTo(5);
        assertThat(n.core.votedFor()).isEqualTo(RaftCore.NONE);
        assertThat(n.core.leader()).isEqualTo(2);
        assertThat(out).containsExactly(new AppendEntriesResp(5, 1, 2, true, 0, 0, 0, 0, 0));

        Node leader = leaderOfThree(new MemoryRaftStorage());
        leader.drain();
        leader.step(new RequestVoteResp(9, 3, 1, false, false));
        assertThat(leader.core.role()).isEqualTo(Role.FOLLOWER);
        assertThat(leader.core.term()).isEqualTo(9);
        assertThat(leader.core.leader()).isEqualTo(RaftCore.NONE);
    }

    @Test
    void staleRequestsAreRejectedWithTheCurrentTerm() {
        Node n = new Node(1, 3, false, storage(new HardState(3, RaftCore.NONE, 0)), SEED);
        assertThat(n.step(new RequestVote(2, 2, 1, 9, 9, false))).containsExactly(new RequestVoteResp(3, 1, 2, false, false));
        assertThat(n.step(new RequestVote(2, 2, 1, 9, 9, true))).containsExactly(new RequestVoteResp(3, 1, 2, false, true));
        assertThat(n.step(heartbeat(2, 2, 1, 0, 0, 0))).containsExactly(new AppendEntriesResp(3, 1, 2, false, 0, 0, 0, 0, 0));
        assertThat(n.step(new AppendEntriesResp(2, 2, 1, true, 5, 0, 0, 0, 0))).as("stale replies are dropped").isEmpty();
        assertThat(n.core.term()).isEqualTo(3);
        assertThat(n.core.leader()).isEqualTo(RaftCore.NONE);
    }

    @Test
    void votesOncePerTermAndOnlyForAnUpToDateLog() {
        Node n = new Node(1, 3, false, storage(new HardState(2, RaftCore.NONE, 0), 1, 2), SEED);
        n.core.step(new RequestVote(3, 2, 1, 2, 2, false));
        Ready rd = n.drain();
        assertThat(rd.messages()).containsExactly(new RequestVoteResp(3, 1, 2, true, false));
        assertThat(rd.hardState()).as("the vote is persisted in the Ready that sends it").isEqualTo(new HardState(3, 2, 0));

        assertThat(n.step(new RequestVote(3, 3, 1, 9, 3, false))).as("already voted in term 3")
                .containsExactly(new RequestVoteResp(3, 1, 3, false, false));
        assertThat(n.step(new RequestVote(3, 2, 1, 2, 2, false))).as("the same candidate asking again")
                .containsExactly(new RequestVoteResp(3, 1, 2, true, false));

        Node m = new Node(1, 3, false, storage(new HardState(2, RaftCore.NONE, 0), 1, 2), SEED);
        assertThat(m.step(new RequestVote(3, 2, 1, 9, 1, false))).as("lower last term, longer log")
                .containsExactly(new RequestVoteResp(3, 1, 2, false, false));
        assertThat(m.step(new RequestVote(3, 3, 1, 1, 2, false))).as("same last term, shorter log")
                .containsExactly(new RequestVoteResp(3, 1, 3, false, false));
        assertThat(m.core.term()).as("the higher term is still adopted").isEqualTo(3);
        assertThat(m.core.votedFor()).isEqualTo(RaftCore.NONE);
    }

    @Test
    void grantingAVoteRestartsTheElectionTimer() {
        // Already in term 1, so the vote request doesn't change term (which would also reset the timer).
        int timeout = new Node(1, 3, false, storage(new HardState(1, RaftCore.NONE, 0)), SEED).tickUntilRoleChanges(20);
        Node n = new Node(1, 3, false, storage(new HardState(1, RaftCore.NONE, 0)), SEED);
        n.tick(timeout - 1);
        n.step(new RequestVote(1, 2, 1, 0, 0, false));
        assertThat(n.core.votedFor()).isEqualTo(2);
        n.tick(timeout - 1);
        assertThat(n.core.role()).isEqualTo(Role.FOLLOWER);
        n.tick(1);
        assertThat(n.core.role()).isEqualTo(Role.CANDIDATE);
    }

    @Test
    void aPreVoteChangesNothingOnTheVoter() {
        Node n = new Node(1, 3, false, storage(new HardState(1, RaftCore.NONE, 0), 1), SEED);
        assertThat(n.step(new RequestVote(2, 2, 1, 1, 1, true))).containsExactly(new RequestVoteResp(2, 1, 2, true, true));
        assertThat(n.step(new RequestVote(2, 3, 1, 0, 0, true))).as("stale log")
                .containsExactly(new RequestVoteResp(1, 1, 3, false, true));
        assertThat(n.core.term()).isEqualTo(1);
        assertThat(n.core.votedFor()).isEqualTo(RaftCore.NONE);
        assertThat(n.core.hasReady()).isFalse();
    }

    @Test
    void aNodeThatHeardFromALeaderIgnoresVotesForAHigherTermUntilTheLeaseRunsOut() {
        Node n = new Node(1, 3, true);
        n.step(heartbeat(1, 2, 1, 0, 0, 0));
        assertThat(n.step(new RequestVote(2, 3, 1, 5, 1, false))).isEmpty();
        assertThat(n.step(new RequestVote(2, 3, 1, 5, 1, true))).isEmpty();
        assertThat(n.core.term()).isEqualTo(1);
        assertThat(n.core.leader()).isEqualTo(2);

        n.tick(10);
        assertThat(n.step(new RequestVote(2, 3, 1, 5, 1, false))).containsExactly(new RequestVoteResp(2, 1, 3, true, false));
    }

    // ---------------------------------------------------------------- replication

    @Test
    void aNewLeaderAppendsANoOpAndProbesEveryFollower() {
        Node n = leaderOfThree(storage(new HardState(1, RaftCore.NONE, 1), 1));
        Ready rd = n.drain();
        assertThat(rd.entries()).containsExactly(LogEntry.noop(2, 2));
        assertThat(rd.messages()).containsExactly(
                new AppendEntries(2, 1, 2, 1, 1, List.of(LogEntry.noop(2, 2)), 1, 0),
                new AppendEntries(2, 1, 3, 1, 1, List.of(LogEntry.noop(2, 2)), 1, 0));
    }

    @Test
    void aFollowerWithATooShortLogHintsItsLastIndex() {
        Node n = new Node(1, 3, false, storage(new HardState(1, RaftCore.NONE, 0), 1), SEED);
        assertThat(n.step(heartbeat(2, 2, 1, 3, 2, 0)))
                .containsExactly(new AppendEntriesResp(2, 1, 2, false, 0, 3, 2, 0, 0));
    }

    @Test
    void aFollowerWithAConflictingEntryHintsTheStartOfThatTerm() {
        Node n = new Node(1, 3, false, storage(new HardState(2, RaftCore.NONE, 0), 1, 2, 2, 2), SEED);
        assertThat(n.step(heartbeat(3, 2, 1, 4, 3, 0)))
                .containsExactly(new AppendEntriesResp(3, 1, 2, false, 0, 4, 2, 2, 0));
    }

    @Test
    void aFollowerTruncatesAtTheFirstConflictAndNeverForAStaleMessage() {
        Node n = new Node(1, 3, false, storage(new HardState(2, RaftCore.NONE, 0), 1, 1, 2, 2), SEED);
        LogEntry x = new LogEntry(3, 3, Bytes.utf8("x"));
        LogEntry y = new LogEntry(4, 3, Bytes.utf8("y"));
        n.core.step(new AppendEntries(3, 2, 1, 2, 1, List.of(x, y), 0, 0));
        Ready rd = n.drain();
        assertThat(rd.truncateFrom()).isEqualTo(3);
        assertThat(rd.entries()).containsExactly(x, y);
        assertThat(rd.messages()).containsExactly(new AppendEntriesResp(3, 1, 2, true, 4, 0, 0, 0, 0));
        assertThat(n.storage.entries()).containsExactly(e(1, 1), e(2, 1), x, y);

        n.core.step(new AppendEntries(3, 2, 1, 1, 1, List.of(e(2, 1)), 0, 0));
        rd = n.drain();
        assertThat(rd.truncateFrom()).as("a delayed duplicate must not cut newer entries").isZero();
        assertThat(rd.messages()).containsExactly(new AppendEntriesResp(3, 1, 2, true, 2, 0, 0, 0, 0));
        assertThat(n.storage.entries()).hasSize(4);
    }

    @Test
    void aFollowerCommitsOnlyWhatTheMessageVerified() {
        Node n = new Node(1, 3, false, storage(new HardState(1, RaftCore.NONE, 0), 1, 1, 1, 1), SEED);
        n.core.step(heartbeat(1, 2, 1, 2, 1, 4));
        Ready rd = n.drain();
        assertThat(n.core.commit()).as("entries 3 and 4 weren't checked against the leader's log").isEqualTo(2);
        assertThat(rd.committedEntries()).containsExactly(e(1, 1), e(2, 1));
        assertThat(rd.hardState()).isEqualTo(new HardState(1, RaftCore.NONE, 2));
    }

    @Test
    void aLeaderCommitsByCountingOnlyEntriesOfItsOwnTerm() {
        // Entries 1 (term 1) and 2 (term 2) are from earlier terms; the leader is in term 3.
        Node n = leaderOfThree(storage(new HardState(2, RaftCore.NONE, 0), 1, 2));
        n.drain();
        assertThat(n.core.term()).isEqualTo(3);
        n.step(new AppendEntriesResp(3, 2, 1, true, 2, 0, 0, 0, 0));
        assertThat(n.core.commit()).as("index 2 is on a majority but is from term 2").isZero();
        n.step(new AppendEntriesResp(3, 2, 1, true, 3, 0, 0, 0, 0));
        assertThat(n.core.commit()).as("the no-op of term 3 commits, and everything before it").isEqualTo(3);
    }

    @Test
    void aLeaderJumpsOverAConflictingTermUsingTheHints() {
        Node n = leaderOfThree(storage(new HardState(3, RaftCore.NONE, 0), 1, 1, 2, 2, 2));
        n.drain();
        assertThat(n.core.term()).isEqualTo(4);
        // Node 2's entry at 5 has term 3, which the leader doesn't have: go to node 2's start of term 3.
        assertThat(n.step(new AppendEntriesResp(4, 2, 1, false, 0, 5, 4, 3, 0))).singleElement()
                .isEqualTo(new AppendEntries(4, 1, 2, 3, 2, n.storage.entries().subList(3, 6), 0, 0));
        // Node 3's entry at 5 has term 1: the leader's last term-1 entry is 2, so try from 3.
        assertThat(n.step(new AppendEntriesResp(4, 3, 1, false, 0, 5, 1, 1, 0))).singleElement()
                .isEqualTo(new AppendEntries(4, 1, 3, 2, 1, n.storage.entries().subList(2, 6), 0, 0));
    }

    @Test
    void staleRejectionsAreIgnored() {
        Node n = leaderOfThree(new MemoryRaftStorage());
        n.drain();
        n.step(new AppendEntriesResp(1, 2, 1, true, 1, 0, 0, 0, 0));
        n.core.propose(Bytes.utf8("a"));
        n.core.propose(Bytes.utf8("b"));
        n.drain();
        n.step(new AppendEntriesResp(1, 2, 1, true, 3, 0, 0, 0, 0));
        assertThat(n.step(new AppendEntriesResp(1, 2, 1, false, 0, 2, 2, 0, 0)))
                .as("node 2 is known to match through 3: a rejection at 2 was overtaken").isEmpty();
        assertThat(n.step(new AppendEntriesResp(1, 3, 1, false, 0, 7, 1, 0, 0)))
                .as("node 3's only outstanding probe is at 0, not 7").isEmpty();
        assertThat(n.core.commit()).isEqualTo(3);
    }

    @Test
    void heartbeatsGoOutEveryTwoTicksAndRepairLostEntries() {
        Node n = leaderOfThree(new MemoryRaftStorage());
        n.drain();
        n.step(new AppendEntriesResp(1, 2, 1, true, 1, 0, 0, 0, 0));
        assertThat(n.core.commit()).isEqualTo(1);
        assertThat(n.tick(1)).isEmpty();
        List<RaftMessage> beat = n.tick(1);
        assertThat(beat).containsExactly(
                heartbeat(1, 1, 2, 1, 1, 1),
                new AppendEntries(1, 1, 3, 0, 0, List.of(LogEntry.noop(1, 1)), 1, 0));

        n.core.propose(Bytes.utf8("a"));
        LogEntry a = new LogEntry(2, 1, Bytes.utf8("a"));
        assertThat(n.drain().messages()).as("node 3's probe is still unanswered, so only node 2 gets it")
                .containsExactly(new AppendEntries(1, 1, 2, 1, 1, List.of(a), 1, 0));
        // That message is lost. Node 2's match hasn't moved since the last heartbeat, so this one re-sends it.
        assertThat(n.tick(2)).first().isEqualTo(new AppendEntries(1, 1, 2, 1, 1, List.of(a), 1, 0));
        n.step(new AppendEntriesResp(1, 2, 1, true, 2, 0, 0, 0, 0));
        assertThat(n.core.commit()).isEqualTo(2);

        n.core.propose(Bytes.utf8("b"));
        LogEntry b = new LogEntry(3, 1, Bytes.utf8("b"));
        assertThat(n.drain().messages()).containsExactly(new AppendEntries(1, 1, 2, 2, 1, List.of(b), 2, 0));
        // Lost too, but node 2 did progress since the last heartbeat: assume it is in flight...
        assertThat(n.tick(2)).first().isEqualTo(heartbeat(1, 1, 2, 2, 1, 2));
        // ...until a whole interval passes without progress.
        assertThat(n.tick(2)).first().isEqualTo(new AppendEntries(1, 1, 2, 2, 1, List.of(b), 2, 0));
    }

    @Test
    void replicationPipelinesUpToTheInflightLimit() {
        // 40-byte messages hold two 4-byte commands (16 + 4 bytes each); at most 2 messages in flight.
        Node n = new Node(new RaftCore.Config(1, List.of(1, 2, 3), 10, 2, 40, 2, false), new MemoryRaftStorage(), SEED);
        n.tickUntilRoleChanges(20);
        n.drain();
        n.step(new RequestVoteResp(1, 2, 1, true, false));
        n.step(new AppendEntriesResp(1, 2, 1, true, 1, 0, 0, 0, 0));
        for (int i = 2; i <= 11; i++) {
            n.core.propose(Bytes.utf8("c%03d".formatted(i)));
        }
        List<AppendEntries> burst = only(n.drain().messages(), AppendEntries.class);
        assertThat(burst).as("node 3 is still being probed, so this is all for node 2").allMatch(a -> a.to() == 2);
        assertThat(burst).extracting(AppendEntries::prevIndex).containsExactly(1L, 3L);
        assertThat(burst).allMatch(a -> a.entries().size() == 2);

        List<AppendEntries> next = only(n.step(new AppendEntriesResp(1, 2, 1, true, 3, 0, 0, 0, 0)), AppendEntries.class);
        assertThat(next).as("one acknowledged message frees one slot").singleElement()
                .satisfies(a -> assertThat(a.prevIndex()).isEqualTo(5));
    }

    @Test
    void aLeaderWithoutAQuorumStepsDown() {
        Node kept = leaderOfThree(new MemoryRaftStorage());
        for (int i = 0; i < 30; i++) {
            kept.tick(1);
            kept.step(new AppendEntriesResp(1, 2, 1, true, 0, 0, 0, 0, 0));
        }
        assertThat(kept.core.role()).isEqualTo(Role.LEADER);

        Node lost = leaderOfThree(new MemoryRaftStorage());
        lost.tick(9);
        assertThat(lost.core.role()).isEqualTo(Role.LEADER);
        lost.tick(1);
        assertThat(lost.core.role()).isEqualTo(Role.FOLLOWER);
        assertThat(lost.core.term()).isEqualTo(1);
        assertThat(lost.core.leader()).isEqualTo(RaftCore.NONE);
    }

    @Test
    void twoLeadersInOneTermIsABug() {
        Node n = leaderOfThree(new MemoryRaftStorage());
        n.drain();
        assertThatThrownBy(() -> n.core.step(heartbeat(1, 3, 1, 0, 0, 0))).isInstanceOf(IllegalStateException.class);
    }

    // ---------------------------------------------------------------- client requests

    @Test
    void requestsOnAFollowerNameTheLeader() {
        Node n = new Node(1, 3, false);
        n.step(heartbeat(1, 2, 1, 0, 0, 0));
        assertThatThrownBy(() -> n.core.propose(Bytes.utf8("x")))
                .isInstanceOfSatisfying(NotLeaderException.class, e -> assertThat(e.leaderHint()).isEqualTo(2));
        assertThatThrownBy(() -> n.core.readIndex(1))
                .isInstanceOfSatisfying(NotLeaderException.class, e -> assertThat(e.leaderHint()).isEqualTo(2));
        Node alone = new Node(1, 3, false);
        assertThatThrownBy(() -> alone.core.propose(Bytes.utf8("x")))
                .isInstanceOfSatisfying(NotLeaderException.class, e -> assertThat(e.leaderHint()).isEqualTo(RaftCore.NONE));
    }

    @Test
    void readIndexWaitsForTheTermsFirstCommitAndThenForAMajority() {
        Node n = leaderOfThree(new MemoryRaftStorage());
        n.drain();
        n.core.readIndex(42);
        assertThat(n.drain().messages()).as("nothing is known committed in this term yet").isEmpty();

        List<RaftMessage> out = n.step(new AppendEntriesResp(1, 2, 1, true, 1, 0, 0, 0, 0));
        assertThat(n.core.commit()).isEqualTo(1);
        assertThat(only(out, AppendEntries.class)).extracting(AppendEntries::readCtx).containsExactly(42L, 42L);

        n.core.readIndex(43);
        n.core.readIndex(44);
        n.drain();
        n.core.step(new AppendEntriesResp(1, 2, 1, true, 1, 0, 0, 0, 44));
        assertThat(n.drain().readStates()).as("an answer to the latest read confirms the earlier ones too")
                .containsExactly(new ReadState(42, 1), new ReadState(43, 1), new ReadState(44, 1));
        assertThatThrownBy(() -> n.core.readIndex(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readsArePendingUntilAMajorityAnswers() {
        Node n = leaderOfThree(new MemoryRaftStorage());
        n.drain();
        n.step(new AppendEntriesResp(1, 2, 1, true, 1, 0, 0, 0, 0));
        n.core.readIndex(5);
        assertThatThrownBy(() -> n.core.readIndex(5)).isInstanceOf(IllegalArgumentException.class);
        n.drain();
        n.core.step(new AppendEntriesResp(1, 3, 1, false, 0, 0, 1, 0, 5));
        assertThat(n.drain().readStates()).as("a rejection at our term still confirms leadership")
                .containsExactly(new ReadState(5, 1));
    }

    @Test
    void emptyCommandsAreReservedForTheNoOp() {
        Node n = new Node(1, 1, false);
        n.tickUntilRoleChanges(20);
        n.drain();
        assertThatThrownBy(() -> n.core.propose(Bytes.EMPTY)).isInstanceOf(IllegalArgumentException.class);
    }

    // ---------------------------------------------------------------- Ready and restart

    @Test
    void aReadyMustBeAdvancedBeforeAnythingElse() {
        Node n = new Node(1, 3, false);
        assertThatCode(() -> n.core.advance(n.core.ready())).as("an empty Ready is fine").doesNotThrowAnyException();
        Ready rd = n.core.ready();
        assertThatThrownBy(n.core::ready).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(n.core::tick).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> n.core.step(heartbeat(1, 2, 1, 0, 0, 0))).isInstanceOf(IllegalStateException.class);
        n.core.advance(rd);
        assertThatThrownBy(() -> n.core.advance(rd)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void eachReadyHoldsOnlyWhatChanged() {
        Node n = new Node(1, 1, false);
        assertThat(n.core.hasReady()).isFalse();
        n.tickUntilRoleChanges(20);
        assertThat(n.core.hasReady()).isTrue();
        n.drain();
        assertThat(n.core.hasReady()).isFalse();
        Ready empty = n.core.ready();
        assertThat(empty.isEmpty()).isTrue();
        n.core.advance(empty);
    }

    @Test
    void aRestartedNodeResumesFromStorageAndReappliesCommittedEntries() {
        MemoryRaftStorage s = storage(new HardState(2, 3, 2), 1, 2, 2);
        Node n = new Node(1, 3, false, s, SEED);
        assertThat(n.core.role()).isEqualTo(Role.FOLLOWER);
        assertThat(n.core.term()).isEqualTo(2);
        assertThat(n.core.votedFor()).isEqualTo(3);
        assertThat(n.core.commit()).isEqualTo(2);
        Ready rd = n.drain();
        assertThat(rd.hardState()).isNull();
        assertThat(rd.entries()).isEmpty();
        assertThat(rd.committedEntries()).containsExactly(e(1, 1), e(2, 2));

        List<Integer> voters = List.of(1, 2, 3);
        RaftCore partial = new RaftCore(RaftCore.Config.of(1, voters), s, new SplittableRandom(1), 1);
        assertThat(partial.ready().committedEntries()).containsExactly(e(2, 2));

        MemoryRaftStorage broken = storage(new HardState(1, RaftCore.NONE, 0), 1);
        assertThatThrownBy(() -> new RaftCore(RaftCore.Config.of(1, voters), broken, new SplittableRandom(1), 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void messagesForOtherNodesAreRejectedAndStrangersIgnored() {
        Node n = new Node(1, 3, false);
        assertThatThrownBy(() -> n.core.step(heartbeat(1, 2, 3, 0, 0, 0))).isInstanceOf(IllegalArgumentException.class);
        assertThat(n.step(heartbeat(1, 9, 1, 0, 0, 0))).isEmpty();
        assertThat(n.core.term()).isZero();
    }

    @Test
    void configValidatesItsSettings() {
        assertThatThrownBy(() -> RaftCore.Config.of(4, List.of(1, 2, 3))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RaftCore.Config.of(1, List.of(1, 1, 2))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RaftCore.Config(1, List.of(1), 2, 2, 10, 64, true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RaftCore.Config(1, List.of(1), 10, 2, 10, 0, true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RaftCore.Config.of(1, List.of(1)).withMaxMessageBytes(0)).isInstanceOf(IllegalArgumentException.class);
    }
}
