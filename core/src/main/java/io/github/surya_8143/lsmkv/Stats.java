package io.github.surya_8143.lsmkv;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * Live counters describing a store's activity since it was opened.
 *
 * <p>Counters are {@link LongAdder}s: many threads can increment them without contending on one
 * memory location, at the cost of a slightly more expensive read. Reads are not a consistent
 * snapshot across counters.
 *
 * <p>Every {@code get} is counted once in {@link #gets()} and once in exactly one "answered by"
 * counter: the layer that knew the key (as a value or a tombstone), or {@link #getMisses()} if no
 * layer did. The {@code record*} methods are for the store's internals, not for applications.
 */
public final class Stats {

    private final LongAdder puts = new LongAdder();
    private final LongAdder deletes = new LongAdder();
    private final LongAdder writeBatches = new LongAdder();
    private final LongAdder userBytes = new LongAdder();
    private final LongAdder gets = new LongAdder();
    private final LongAdder getsFromMemtable = new LongAdder();
    private final LongAdder getsFromImmutable = new LongAdder();
    private final LongAdder[] getsFromLevel = new LongAdder[Options.MAX_LEVELS_LIMIT];
    private final LongAdder getMisses = new LongAdder();
    private final LongAdder scans = new LongAdder();
    private final LongAdder walRecords = new LongAdder();
    private final LongAdder walBytes = new LongAdder();
    private final LongAdder walSyncs = new LongAdder();
    private final LongAdder flushes = new LongAdder();
    private final LongAdder flushBytes = new LongAdder();
    private final LongAdder bloomChecks = new LongAdder();
    private final LongAdder bloomNegatives = new LongAdder();
    private final LongAdder bloomFalsePositives = new LongAdder();
    private final LongAdder blockReads = new LongAdder();
    private final LongAdder cacheHits = new LongAdder();
    private final LongAdder cacheMisses = new LongAdder();
    private final LongAdder cacheEvictions = new LongAdder();
    private final LongAdder leakedIterators = new LongAdder();
    private final LongAdder slowdownStalls = new LongAdder();
    private final LongAdder memtableStalls = new LongAdder();
    private final LongAdder level0Stalls = new LongAdder();
    private final LongAdder stallNanos = new LongAdder();
    private volatile String backgroundError;
    private final LongAdder[] compactions = new LongAdder[Options.MAX_LEVELS_LIMIT];
    private final LongAdder[] compactionBytesRead = new LongAdder[Options.MAX_LEVELS_LIMIT];
    private final LongAdder[] compactionBytesWritten = new LongAdder[Options.MAX_LEVELS_LIMIT];
    private final LongAdder trivialMoves = new LongAdder();

    /** Creates zeroed counters. */
    public Stats() {
        for (int i = 0; i < Options.MAX_LEVELS_LIMIT; i++) {
            getsFromLevel[i] = new LongAdder();
            compactions[i] = new LongAdder();
            compactionBytesRead[i] = new LongAdder();
            compactionBytesWritten[i] = new LongAdder();
        }
    }

    /** Put operations applied, including those inside batches. */
    public long puts() {
        return puts.sum();
    }

    /** Delete operations applied, including those inside batches. */
    public long deletes() {
        return deletes.sum();
    }

    /** Calls to {@code write}, {@code put} or {@code delete}; each applies one batch. */
    public long writeBatches() {
        return writeBatches.sum();
    }

    /** Bytes the application asked to write: key and value of every put, key of every delete. */
    public long userBytes() {
        return userBytes.sum();
    }

    /**
     * Write amplification: bytes the store wrote to disk (log, flushed tables, compaction outputs) per
     * byte the application wrote; {@code NaN} before the first write. Tables are prefix-compressed
     * but carry an index and a Bloom filter, so one flushed copy costs about one byte per user byte;
     * every compaction that rewrites the data adds about one more.
     */
    public double writeAmplification() {
        return ratio(walBytes() + flushBytes() + compactionBytesWritten(), userBytes());
    }

    /** {@link #writeAmplification()} without the log: what flushes and compactions cost on their own. */
    public double writeAmplificationWithoutWal() {
        return ratio(flushBytes() + compactionBytesWritten(), userBytes());
    }

    private static double ratio(long written, long user) {
        return user == 0 ? Double.NaN : (double) written / user;
    }

    /** Calls to {@code get}. */
    public long gets() {
        return gets.sum();
    }

    /** Gets answered by the active memtable. */
    public long getsFromMemtable() {
        return getsFromMemtable.sum();
    }

    /** Gets answered by the immutable memtable waiting to be flushed. */
    public long getsFromImmutable() {
        return getsFromImmutable.sum();
    }

    /** Gets answered by a table on {@code level}. */
    public long getsFromLevel(int level) {
        return getsFromLevel[level].sum();
    }

    /** Gets for keys no layer knew. */
    public long getMisses() {
        return getMisses.sum();
    }

    /** Calls to {@code scan}. */
    public long scans() {
        return scans.sum();
    }

    /** Records appended to the write-ahead log; with group commit, one record can hold many batches. */
    public long walRecords() {
        return walRecords.sum();
    }

    /** Bytes appended to the write-ahead log, framing included. */
    public long walBytes() {
        return walBytes.sum();
    }

    /** fsyncs of the write-ahead log. */
    public long walSyncs() {
        return walSyncs.sum();
    }

    /** Memtables flushed to level-0 tables. */
    public long flushes() {
        return flushes.sum();
    }

    /** Bytes of tables written by flushes. */
    public long flushBytes() {
        return flushBytes.sum();
    }

    /** Bloom filter checks made by point lookups. */
    public long bloomChecks() {
        return bloomChecks.sum();
    }

    /** Checks where the filter said "definitely absent", each one saving a block read. */
    public long bloomNegatives() {
        return bloomNegatives.sum();
    }

    /** Checks where the filter said "maybe" but the table didn't have the key. */
    public long bloomFalsePositives() {
        return bloomFalsePositives.sum();
    }

    /** Data blocks read from disk (not served by the block cache). */
    public long blockReads() {
        return blockReads.sum();
    }

    /** Data block lookups served by the block cache. */
    public long cacheHits() {
        return cacheHits.sum();
    }

    /** Data block lookups the block cache couldn't serve. */
    public long cacheMisses() {
        return cacheMisses.sum();
    }

    /** Blocks evicted from the block cache to make room. */
    public long cacheEvictions() {
        return cacheEvictions.sum();
    }

    /** Scan iterators that were garbage collected without being closed (each pinned its tables until then). */
    public long leakedIterators() {
        return leakedIterators.sum();
    }

    /** Writes delayed by 1 ms because level 0 reached {@code l0SlowdownTrigger}. */
    public long slowdownStalls() {
        return slowdownStalls.sum();
    }

    /** Times a write waited because the memtable was full and the previous one was still being flushed. */
    public long memtableStalls() {
        return memtableStalls.sum();
    }

    /** Times a write waited because level 0 reached {@code l0StopTrigger}. */
    public long level0Stalls() {
        return level0Stalls.sum();
    }

    /** Total time writes spent delayed or waiting, in nanoseconds. */
    public long stallNanos() {
        return stallNanos.sum();
    }

    /**
     * The first failure that disabled writes (writing the log, a table or the MANIFEST, in the
     * foreground or the background), or {@code null} if there was none.
     */
    public String backgroundError() {
        return backgroundError;
    }

    /** Records the failure that disabled writes. */
    public void recordBackgroundError(Throwable failure) {
        backgroundError = String.valueOf(failure);
    }

    /** Compactions (trivial moves included) whose inputs came from {@code level}. */
    public long compactions(int level) {
        return compactions[level].sum();
    }

    /** Bytes of tables on {@code level} that compactions read. */
    public long compactionBytesRead(int level) {
        return compactionBytesRead[level].sum();
    }

    /** Bytes of tables that compactions wrote to {@code level}. */
    public long compactionBytesWritten(int level) {
        return compactionBytesWritten[level].sum();
    }

    /** Bytes compactions read, over all levels. */
    public long compactionBytesRead() {
        return sum(compactionBytesRead);
    }

    /** Bytes compactions wrote, over all levels. */
    public long compactionBytesWritten() {
        return sum(compactionBytesWritten);
    }

    /** Compactions over all levels. */
    public long compactions() {
        return sum(compactions);
    }

    /** Compactions that just moved a table one level down, rewriting nothing. */
    public long trivialMoves() {
        return trivialMoves.sum();
    }

    /**
     * Records a compaction from {@code level} into {@code outputLevel} ({@code level + 1}, or the same
     * level for a universal merge of level-0 runs); byte counts are per level, indexed like the stats.
     */
    public void recordCompaction(int level, int outputLevel, long readFromLevel, long readFromNext, long written) {
        compactions[level].increment();
        compactionBytesRead[level].add(readFromLevel);
        compactionBytesRead[outputLevel].add(readFromNext);
        compactionBytesWritten[outputLevel].add(written);
    }

    /** Records a trivial move from {@code level} to the next one. */
    public void recordTrivialMove(int level) {
        compactions[level].increment();
        trivialMoves.increment();
    }

    private static long sum(LongAdder[] adders) {
        long total = 0;
        for (LongAdder a : adders) {
            total += a.sum();
        }
        return total;
    }

    /** Records an iterator the cleaner found unclosed. */
    public void recordLeakedIterator() {
        leakedIterators.increment();
    }

    /** Records a 1 ms slowdown delay that lasted {@code nanos}. */
    public void recordSlowdownStall(long nanos) {
        slowdownStalls.increment();
        stallNanos.add(nanos);
    }

    /** Records a wait for the immutable memtable's flush that lasted {@code nanos}. */
    public void recordMemtableStall(long nanos) {
        memtableStalls.increment();
        stallNanos.add(nanos);
    }

    /** Records a wait for level 0 to shrink below the stop trigger that lasted {@code nanos}. */
    public void recordLevel0Stall(long nanos) {
        level0Stalls.increment();
        stallNanos.add(nanos);
    }

    /** Records a block cache hit. */
    public void recordCacheHit() {
        cacheHits.increment();
    }

    /** Records a block cache miss. */
    public void recordCacheMiss() {
        cacheMisses.increment();
    }

    /** Records a block cache eviction. */
    public void recordCacheEviction() {
        cacheEvictions.increment();
    }

    /** Records a Bloom filter check. */
    public void recordBloomCheck() {
        bloomChecks.increment();
    }

    /** Records a Bloom filter "definitely absent". */
    public void recordBloomNegative() {
        bloomNegatives.increment();
    }

    /** Records a Bloom filter false positive. */
    public void recordBloomFalsePositive() {
        bloomFalsePositives.increment();
    }

    /** Records a data block read from disk. */
    public void recordBlockRead() {
        blockReads.increment();
    }

    /** Records one flush that wrote a table of {@code bytes} bytes. */
    public void recordFlush(long bytes) {
        flushes.increment();
        flushBytes.add(bytes);
    }

    /** Records one log record of {@code bytes} bytes. */
    public void recordWalRecord(long bytes) {
        walRecords.increment();
        walBytes.add(bytes);
    }

    /** Records one log fsync. */
    public void recordWalSync() {
        walSyncs.increment();
    }

    /** Records one applied put. */
    public void recordPut() {
        puts.increment();
    }

    /** Records one applied delete. */
    public void recordDelete() {
        deletes.increment();
    }

    /** Records one applied batch. */
    public void recordWriteBatch() {
        writeBatches.increment();
    }

    /** Records {@code bytes} of keys and values written by the application. */
    public void recordUserBytes(long bytes) {
        userBytes.add(bytes);
    }

    /** Records a call to {@code get}. */
    public void recordGet() {
        gets.increment();
    }

    /** Records a get answered by the active memtable. */
    public void recordGetFromMemtable() {
        getsFromMemtable.increment();
    }

    /** Records a get answered by the immutable memtable. */
    public void recordGetFromImmutable() {
        getsFromImmutable.increment();
    }

    /** Records a get answered by a table on {@code level}. */
    public void recordGetFromLevel(int level) {
        getsFromLevel[level].increment();
    }

    /** Records a get no layer could answer. */
    public void recordGetMiss() {
        getMisses.increment();
    }

    /** Records a call to {@code scan}. */
    public void recordScan() {
        scans.increment();
    }

    /** Returns every counter by a snake_case name, in a stable order, for printing and {@code INFO}. */
    public Map<String, Long> snapshot() {
        Map<String, Long> out = new LinkedHashMap<>();
        out.put("puts", puts());
        out.put("deletes", deletes());
        out.put("write_batches", writeBatches());
        out.put("user_bytes", userBytes());
        out.put("gets", gets());
        out.put("gets_from_memtable", getsFromMemtable());
        out.put("gets_from_immutable", getsFromImmutable());
        for (int level = 0; level < getsFromLevel.length; level++) {
            out.put("gets_from_l" + level, getsFromLevel(level));
        }
        out.put("get_misses", getMisses());
        out.put("scans", scans());
        out.put("wal_records", walRecords());
        out.put("wal_bytes", walBytes());
        out.put("wal_syncs", walSyncs());
        out.put("flushes", flushes());
        out.put("flush_bytes", flushBytes());
        out.put("bloom_checks", bloomChecks());
        out.put("bloom_negatives", bloomNegatives());
        out.put("bloom_false_positives", bloomFalsePositives());
        out.put("block_reads", blockReads());
        out.put("cache_hits", cacheHits());
        out.put("cache_misses", cacheMisses());
        out.put("cache_evictions", cacheEvictions());
        for (int level = 0; level < compactions.length; level++) {
            out.put("compactions_l" + level, compactions(level));
        }
        for (int level = 0; level < compactions.length; level++) {
            out.put("compaction_read_bytes_l" + level, compactionBytesRead(level));
        }
        for (int level = 0; level < compactions.length; level++) {
            out.put("compaction_written_bytes_l" + level, compactionBytesWritten(level));
        }
        out.put("trivial_moves", trivialMoves());
        out.put("leaked_iterators", leakedIterators());
        out.put("slowdown_stalls", slowdownStalls());
        out.put("memtable_stalls", memtableStalls());
        out.put("level0_stalls", level0Stalls());
        out.put("stall_micros", stallNanos() / 1_000);
        return out;
    }

    @Override
    public String toString() {
        return "Stats" + snapshot();
    }
}
