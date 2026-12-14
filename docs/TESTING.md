# Testing

`.\mvnw.cmd -B verify` (or `./mvnw -B verify`) runs everything below at build-sized settings. `-Pstress` runs the nightly sizes. Every randomized test prints or records its seed so a failure can be replayed.

| Kind | What it proves | Where | Per build | Nightly |
|---|---|---|---|---|
| Unit | Each component in isolation | `*Test` next to each package | always | always |
| Model-based | The store behaves exactly like a `TreeMap` through flushes, compactions and reopens, under 24 configurations (Bloom on/off × cache on/off × restart interval 1/16 × three tree shapes, one of them universal compaction) | `LsmStoreOracleTest`, `testkit/OracleModel` | 1,000 sequences | 50,000 (10,000 on the Windows runner) |
| Layout invariants | Every MANIFEST the store commits lists each table once, keeps L0 newest first and deeper levels sorted and disjoint, and names only tables that exist with the recorded size; no listed table is ever deleted | `testkit/InvariantChecker` (in the oracle, stress and compaction tests) | always | always |
| Compaction | The newest value wins across levels; tombstones shadow until a base-level compaction drops both; trivial moves; the compact pointer rotates; deleting everything leaves no tables (both styles); the picker's scores and universal windows | `CompactionTest`, `UniversalCompactionTest`, `TombstoneGcTest`, `CompactionPickerTest` | always | always |
| Concurrency | 8 writers, 8 readers and 2 scanners during constant flushes and compactions: no value goes backwards, no completed write is missed, scans stay sorted, and the final state survives a reopen; the lock-free skip list publishes nodes safely | `ConcurrencyStressTest` (both styles), `SkipListConcurrencyTest`, `testkit/IteratorLeakCheck` (every test) | 10 s per style | 300 s per style |
| Read-path I/O | Absent keys read no data blocks (only false positives do); a hot key is read from disk once; theoretical false-positive rates hold | `BloomReadTest`, `BlockCacheTest`, `BloomFilterTest` (with `testkit/CountingEnv`) | always | always |
| Reference models | The LRU matches `LinkedHashMap(accessOrder = true)`; Murmur3 matches Guava on 10k inputs; the loser tree merges like the heap with log₂k comparisons | `LruCacheTest`, `Murmur3Test`, `LoserTreeTest` | always | always |
| Format / corruption | Every truncation and byte flip is detected, never misread | `LogTest`, `FramedRecordTest`, `WriteBatchCodingTest` | always | always |
| Process crash | No acknowledged write lost, no phantom write | `DurabilityCrashIT`, `testkit/CrashHarness` | 25 rounds | 500 |
| Crash mid-flush | Every flush step and the MANIFEST rename are crash-safe; recovery leaves no debris and is idempotent | `FlushCrashPointIT` | 3 points × 4 rounds + 1 | same |
| Crash mid-compaction | A crash after the outputs are written, or after the MANIFEST names them, loses nothing; recovery deletes the outputs or the inputs as orphans | `CompactionCrashPointIT` | 2 points × 4 rounds | same |
| Power loss | Each sync policy keeps what it promises, including when the power goes mid-compaction (both styles) | `PowerLossTest`, `PowerLossCompactionTest`, `GroupCommitTest`, `WalFailureTest` | always | always |
| Background errors | A failed flush or compaction makes writes fail fast while reads keep working, and close still succeeds; open iterators keep compacted-away files readable | `BackgroundErrorTest`, `PinnedFilesTest` | always | always |
| Shutdown races | Closing the store while the periodic syncer is inside a log fsync loses nothing and records no error (an interrupt there would close the log's channel) | `PeriodicSyncCloseTest` | always | always |
| RESP codec | Commands parse the same however TCP splits them (every byte boundary, random chunks); inline commands follow Redis's quoting; malformed or oversized input is a protocol error; headers alone can't make the parser allocate what they declare | `RespParserTest`, `RespParserFuzzTest`, `RespWriterTest` | 300 random tries | same |
| Commands | Every command's exact reply bytes, arity and option errors, binary safety, atomic `DEL`/`MSET`, the reply-size limit, and store failures answered with an error, not a crash | `CommandHandlerTest` | always | always |
| Server end to end | A real client (Jedis) runs every command, every byte value, 1 MiB values and 200 concurrent clients; 10,000 pipelined commands get their replies in order under each fsync mode, and `always` group-commits them; a client that never reads is paused and can't stall others; writes survive a restart and a killed server; the packaged jar runs with `java -jar` and reports its version in `INFO` | `RespServerIT`, `PipelineIT`, `BackpressureIT`, `ServerRestartIT`, `PackagedJarIT` | always | always |
| Raft rules | Each rule of the Raft core on hand-built inputs: timeouts, vote rules, pre-vote, the lease, conflict hints, stale rejections, flow control, the Figure 8 commit rule, check-quorum, ReadIndex, the Ready contract, restarts | `RaftCoreTest`, `RaftLogTest`, `MemoryRaftStorageTest`, `RaftTypesTest` | always | always |
| Raft simulation | Random runs of 3- and 5-node clusters, with lost, delayed, duplicated and reordered messages, crashes (including between persisting and sending), restarts and partitions, keep Raft's safety properties and linearizable reads after every step, then converge once the faults stop | `RaftSimulationTest`, `testkit/SimCluster`, `testkit/SimNetwork` | 100 seeds × 2,000 steps | 10,000 seeds |
| Raft scenarios | The classic cases, steered by hand: elections, re-election, a stale log can't win, a minority can't commit, healing, conflict hints, a stale leader steps down, the paper's Figure 8, one node, ReadIndex; the simulator's own checks fire on broken logs | `RaftScenarioTest`, `SimClusterTest` | always | always |
| Raft log and state machine | The Raft log and hard state survive power loss, a torn last record is cut off and damage before valid records is corruption, saves that would break the log are refused, a second open is refused; commands round-trip; each applied entry is one atomic batch with its index, so after a power loss the applied index matches the data exactly; replies match single-node mode | `FileRaftStorageTest`, `CommandCodecTest`, `KvStateMachineTest` | always | always |
| Raft runtime | One thread drives the core: proposals that arrive together share one log sync, a restart resumes without re-applying and re-applies what the store lost, a write proposed by a deposed leader fails instead of getting another entry's reply, reads on the leader see every acknowledged write, a storage failure stops the node and fails every request | `RaftServerTest` (with an in-memory `LocalNetwork` that can cut nodes off) | always | always |
| Raft transport | Messages round-trip and malformed ones are corruption; messages flow both ways in order, a restarted peer is reached again, sending never blocks and a peer that stops reading is reconnected, a bad frame closes only its connection, messages for another node or from a stranger are dropped | `MessageCodecTest`, `TcpTransportTest` | always | always |
| Cluster end to end | Three nodes over TCP: 1,000 writes reach every store; followers redirect; commands keep their single-node meaning; pipelined replies stay in order; the leader is stopped during 10,000 writes and nothing acknowledged is lost; a follower catches up after missing 3 MB; reads on the leader are never stale; three `java -jar` processes survive killing the leader | `ClusterIT`, `ClusterFailoverIT`, `FollowerCatchUpIT`, `LinearizableReadIT`, `PackagedJarIT`, `ClusterConfigTest`, `MainTest` | always | always |
| Benchmark baselines | Bitcask rebuilds its index on open, cuts a torn or corrupt tail, keeps its sync promises and survives concurrent use; RocksDB and the in-memory map agree with the store on the same operations, including unsigned key order; every store runs every DbBench workload at a tiny size, so a broken harness fails the build | `BitcaskStoreTest`, `BaselineStoresTest`, `DbBenchSmokeTest` (bench module) | always | always |

## Model-based testing (the oracle)

[`OracleModel`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/OracleModel.java) generates random sequences of `Put`, `Delete`, `Get`, `Scan(start, end, limit)`, `Batch`, `Reopen`, `Flush` and `CompactAll` over a 200-key space. Each sequence also draws one of 24 store configurations, so every combination of Bloom filters, block cache, restart interval and tree shape is exercised in every build. The shapes are the `forTesting()` sizes; a tiny tree (2 KiB memtables and tables, a 4 KiB level 1 doubling per level, level-0 triggers 2/3/4), where a sequence's few dozen KB spread over several levels and writes hit every kind of stall; and the same tiny sizes with universal compaction. An `InvariantChecker` wraps each sequence's env (see below). The key space mixes `k%03d` strings, prefixes like `k1`/`k10`, big-endian integers with the high bit set, and `0x00`/`0xFF`. Every operation is mirrored into a `TreeMap` with unsigned byte order, and every read must agree.

jqwik shrinks a failing sequence to a minimal one. `OracleModelTest` checks the oracle itself: planted bugs (a lost delete, an unbounded scan, a dropped batch) must be caught.

Run one property with its statistics shown:
```
.\mvnw.cmd -B -pl core test "-Dtest=LsmStoreOracleTest" "-Djqwik.reporting.onlyfailures=false"
```

## Layout invariants: `InvariantChecker`

[`InvariantChecker`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/InvariantChecker.java) is an env wrapper. `VersionSet.logAndApply` ends every layout change by renaming `MANIFEST.tmp` over `MANIFEST`, so after each such rename the checker reads the MANIFEST back from disk and checks it independently of the store's code:
- no table is listed twice;
- level 0 is newest first;
- every deeper level is sorted and its tables don't overlap;
- every listed table exists on disk with the recorded size.

It also flags the deletion of any table the latest MANIFEST still lists. Violations are collected, not thrown, so the store behaves exactly as without the checker; tests call `assertClean()` at the end. The store runs its own `Version.checkInvariants()` before each MANIFEST write (in paranoid mode), so the checker is a second, outside opinion that also covers what is on disk.

As a check, making `logAndApply` mark trivially moved tables obsolete (they would then be deleted while still listed) fails `CompactionTest` with "12 invariant violation(s) after 35 MANIFEST(s): deleted table 23 while the MANIFEST still lists it …".

## Crash testing

A child JVM ([`CrashWriterMain`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/CrashWriterMain.java)) writes `key(i) → value(i)` with `EveryWrite` and prints `ACK i` after each put returns. [`CrashHarness`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/CrashHarness.java) stops it in one of two ways:
- kills it 50–800 ms after it is ready (`destroyForcibly`: `SIGKILL` on Linux, `TerminateProcess` on Windows);
- or starts it with `-Dlsmkv.crashpoint=wal.after-append|wal.after-sync` and a random skip count, so [`CrashPoints`](../core/src/main/java/io/github/surya_8143/lsmkv/testing/CrashPoints.java) calls `Runtime.halt(77)` at that exact line.

The harness then reopens the directory and checks:
- every acknowledged key has its exact value;
- the keys present form a gap-free prefix;
- at most the one in-flight write appears beyond the last acknowledgement.

`CrashHarnessTest` proves the verifier rejects lost, wrong, missing and phantom keys.

**Reading the child's output reliably.** The harness knows what was acknowledged only from the `ACK` lines it has read, and at the moment of a kill it may be a line or two behind. On Linux, `Process.destroyForcibly()` also closes the pipe from the child, so those unread lines are lost. The harness then believes fewer writes were acknowledged, and a correct store fails "at most one unacknowledged write". That happened once in 500 nightly rounds on `ubuntu-latest`. Kills therefore go through `ChildJvm.kill` (`ProcessHandle.destroyForcibly()`, which leaves the pipe open), and `CrashHarnessTest.aKilledChildsOutputCanStillBeReadInFull` guards it. The child's stderr now has its own pipe, so a log line can't interleave with an `ACK`. The harness also fails loudly, with the round's details, if its reader didn't finish. Replay a failure with `-Dlsmkv.crash.seed=<seed>`, which is printed at the start of each run.

The writer uses a 4 KiB memtable, so it flushes every few writes and compacts every dozen or so, and kills land mid-flush and mid-compaction too. The crash points are:
- `wal.after-append`, `wal.after-sync`;
- `flush.after-table-write`, `flush.after-manifest`;
- `compaction.after-outputs`, `compaction.after-manifest`;
- `manifest.after-tmp-write`.

A MANIFEST crash point can fire inside the child's own recovery, before it acknowledges anything; the harness treats that as a crash during recovery and verifies the next recovery. `FlushCrashPointIT` and `CompactionCrashPointIT` additionally check the files after every crash:
- no orphan `.sst`;
- no `MANIFEST.tmp`;
- every table the MANIFEST names exists;
- a second recovery gives the same result.

## Why kill -9 isn't enough: power-loss simulation

A killed process leaves its writes in the OS page cache, so crash tests can't tell whether data was fsynced. [`FaultInjectionEnv`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/FaultInjectionEnv.java) wraps the real file system and records, per file, how many bytes were synced and whether its creation was made durable with a directory fsync. `simulatePowerLoss()` then does what a power cut does:
- invalidates every open handle;
- deletes files that were never made durable;
- cuts the rest back to their synced length, optionally keeping a random prefix of the unsynced bytes, which produces torn records.

`fakeSync` makes "durable" writes nearly free, so these tests run fast. As a check, removing the directory fsync from `LsmStore.open` makes every power-loss test fail.

`cutPowerAfterRenameTo("MANIFEST")` cuts the power at one exact moment: a new MANIFEST has taken effect, but the directory sync after it hasn't run. `PowerLossCompactionTest` does this during a compaction, and the first version of the test **found a real bug**. The compaction's output tables were fsynced, but their directory entries only became durable with the sync *after* the rename. The cut therefore left a durable MANIFEST naming tables that no longer existed, and the store couldn't open (`NoSuchFileException: 000081.sst`). Flushes had the same window. `Manifest.write` now also syncs the directory *before* the rename, as RocksDB does before it commits a flush or compaction. The test's second half cuts the power at random moments while compactions run in the background, ten cycles per style. The simulation also injects write and fsync failures (`failAfterBytes`, `failSyncs`).

Simplifications: renames, deletes and truncations are durable immediately, and unsynced data is lost as a prefix; real write-back can persist later pages first, and zero-filled tails are tested separately in `LogTest`.

## Raft: deterministic simulation

`RaftCore` has no threads, clocks or I/O (see [DESIGN.md, chapter 8](DESIGN.md#8-raft-a-deterministic-core-tested-by-simulation)). A whole cluster therefore runs inside one test thread, and a seed fixes everything that happens. [`SimCluster`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/SimCluster.java) runs 3 or 5 cores, each with a `MemoryRaftStorage`, over [`SimNetwork`](../core/src/test/java/io/github/surya_8143/lsmkv/testkit/SimNetwork.java).

**A random run** has 2,000 steps. Each step does one of:
- deliver 1–8 messages that are due (half of all steps, when any are due);
- tick a random node;
- propose a command at a node that thinks it leads;
- ask a leader for a read point;
- inject a fault: crash a node, restart one from its storage, split the nodes into two random sides, or heal. Each seed picks the fault rate: 0.5%, 2% or 5% of the steps.

**The network** delays each message by up to 5 steps, drops 5% of messages, duplicates 2%, and delivers the rest in random order.

**Each seed also picks** the cluster size, whether pre-vote is on, and the message size limit. The limit is 1 MiB, or 64 bytes, so that every message carries one entry and catching up takes many round trips.

**Handling Readies.** After every action, each node's Ready is handled as the runtime will handle it: persist, send, apply, advance. In 1 Ready in 500 the node crashes after persisting and before sending, a moment the contract says must be safe.

**Checked after every step:**
- **Election Safety:** at most one leader per term. The leader of every term ever seen is recorded.
- **Log Matching:** if two nodes' persisted logs hold an entry with the same index and term, the logs are identical up to that entry.
- **Leader Completeness:** a leader of term T holds every entry committed in an earlier term.
- **State Machine Safety:**
  - every node applies the same entry at each index, checked against one global sequence of applied entries;
  - no two nodes ever report different committed entries at the same index.
- **Linearizable reads:** a read point is at least the index of every write acknowledged before the read was asked. A proposal counts as acknowledged when the node that proposed it applies an entry with the same index, term and command. That is when the Phase 8 server will reply to the client.

**Then liveness.** The run heals the network, restarts every crashed node and turns faults off. Within 500 steps the cluster must converge:
- one leader, followed by every node in the same term;
- identical logs;
- everything committed and applied everywhere;
- every acknowledged proposal applied on every node, at its index.

**Seeds.** Each build runs 100 seeds from a random base, and the nightly job runs 10,000. The output names the base:

```
raft simulation: 100 seeds from 126039907069596847, 6392 acknowledged proposals, slowest convergence 68 steps
```

A failure prints the seed, the step, every node's state and the last 60 events. This replays it exactly:

```
.\mvnw.cmd -B -pl core test "-Dtest=RaftSimulationTest" "-Dlsmkv.raft.seed=<seed>"
```

`RaftSimulationTest.aSeedReplaysExactly` and `SimClusterTest.theSameSeedGivesTheSameRun` check that a seed always gives the same run. The rest of `SimClusterTest` checks that the invariant checks fire on logs that break them.

Locally, 10,000 seeds (20 million random steps) took 16 s. 629,952 proposals were acknowledged, and every run converged within 135 fault-free steps.

**What it found.** During development the simulator found three liveness problems in the core. Each is fixed and covered by a unit test:
- **Slow catch-up.** With 64-byte messages, a follower far behind gained one message per round trip. The leader now streams up to 64 messages ahead (replicate mode).
- **Flooding.** Resending the whole window to a slow follower on every heartbeat sent messages faster than the network delivered them. A heartbeat now resends one message.
- **Mode flipping.** Delayed and duplicated rejections, arriving after the leader had found the match point, threw followers back into probe mode again and again. Stale rejections are now ignored (`rejectedIndex`).

**Scenario tests.** [`RaftScenarioTest`](../core/src/test/java/io/github/surya_8143/lsmkv/raft/RaftScenarioTest.java) steers a fault-free `SimCluster` by hand: tick one node, deliver or drop chosen messages, crash, restart, partition. Every invariant check still runs after each step. The Figure 8 test writes the paper's logs straight into storage, then plays the figure out message by message.

**Planted bugs.** To make sure the checks can fail, seven bugs were planted in `RaftCore` one at a time. The simulator ran 2,000 seeds against each, and the unit and scenario tests ran too. All seven were caught:

| Planted bug | The simulator reported | Also caught by |
|---|---|---|
| Commit by counting, without the term check | a linearizability failure | `aLeaderCommitsByCountingOnlyEntriesOfItsOwnTerm`, the Figure 8 scenario |
| Vote without the election restriction | Leader Completeness | `votesOncePerTermAndOnlyForAnUpToDateLog`, `aNodeWithAStaleLogCannotWin` |
| Vote more than once per term | Election Safety | `votesOncePerTermAndOnlyForAnUpToDateLog`, the Figure 8 scenario |
| A follower commits beyond what the message verified | State Machine Safety | `aFollowerCommitsOnlyWhatTheMessageVerified` |
| Accept AppendEntries from a stale term | the core's own check: two leaders in one term | `staleRequestsAreRejectedWithTheCurrentTerm`, the minority-partition scenario |
| Answer reads without a quorum | a linearizability failure | both ReadIndex unit tests, the ReadIndex scenario |
| No no-op on election | liveness: no convergence | 9 unit tests and 3 scenarios |

## Replication: real nodes

The simulator checks the Raft core; these tests check everything around it: the Raft thread, the log on disk, TCP and the server. [`TestCluster`](../core/src/test/java/io/github/surya_8143/lsmkv/cluster/TestCluster.java) starts three `ClusterNode`s in the test's JVM, on free ports, each with its own directory, and can stop and restart any of them on the same ports. The nodes tick every 40 ms instead of 10 ms, so elections take 0.4–0.8 s: each node fsyncs a real Raft log, and on GitHub's Windows runners one slow fsync could otherwise start an election a test didn't ask for. `RaftServerTest` uses the same tick, and its read test follows leadership if it moves anyway.

- **`ClusterFailoverIT`.** 32 clients write 10,000 keys between them. Each follows `NOTLEADER`, and on a timeout or a dropped connection it moves to the next node. One client writing alone would wait for two fsyncs in turn per write; on GitHub's Windows runners that is over 18 ms, and the test timed out there. Concurrent writes share fsyncs, as real clients' would: with 8 clients the Windows runner needed 91 s, so the test uses 32. After a third of the writes the test stops the leader. A new leader must appear within 2 s, and every acknowledged write must then be readable. The old leader is restarted and must catch up until all three stores hold identical contents. A typical run prints:

  ```
  failover: new leader 1 elected 412 ms after stopping 3; 32 clients, 462 retries
  ```

- **`FollowerCatchUpIT`.** A stopped follower misses about 3 MB of writes and two deletes, then catches up to exactly the leader's contents. A second test stops all three nodes and restarts them; every write survives.
- **`LinearizableReadIT`.** One client writes increasing values to a key while three others read it from the leader. A read must never return a value older than the newest write acknowledged before the read began. Reads sent to followers are redirected.
- **`PackagedJarIT`** runs three separate `java -jar ... node` processes, finds the leader through `INFO cluster`, kills it, writes through the new leader, and restarts the old one. It must catch up and redirect to the new leader.

**What `LinearizableReadIT` can't see.** On a healthy leader, a read served without ReadIndex would still be fresh, so this test would pass without the check. The case ReadIndex exists for is a deposed leader that doesn't know it yet. `RaftServerTest.aCutOffLeaderIsReplacedAndItsUncommittedWriteFails` cuts a leader off with the in-memory network and checks that its reads and writes fail. The simulator checks every read against the acknowledged writes.

**Planted bugs.** As with the core, bugs were planted in the runtime and the transport one at a time. All eight were caught:

| Planted bug | Caught by |
|---|---|
| A write is answered with whatever entry applies at its index, whatever the term | `aCutOffLeaderIsReplacedAndItsUncommittedWriteFails` |
| Pending reads survive a lost leadership | `aCutOffLeaderIsReplacedAndItsUncommittedWriteFails` |
| The stored commit index isn't raised to the store's applied index on restart | `aRestartResumesFromTheStoreWithoutReapplying`, `aStateMachineAheadOfTheLogIsRefused` |
| One event per round instead of a batch | `proposalsThatArriveTogetherShareOneLogSync` |
| `send` waits for room in the peer's queue | `sendingNeverBlocksAndAPeerThatStopsReadingIsReconnected` |
| No stall detection for a peer that stops reading | `sendingNeverBlocksAndAPeerThatStopsReadingIsReconnected` |
| Messages for another node, or from a stranger, are delivered | `messagesForAnotherNodeOrFromAStrangerAreDropped` |
| No frame size limit | `aMalformedFrameClosesOnlyThatConnection` |
