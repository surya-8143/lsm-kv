package io.github.surya_8143.lsmkv.bench.baseline;

import java.util.Map;

/**
 * What a baseline store reports to {@code DbBench}, which reads the same things from
 * {@code LsmStore} directly.
 */
public interface BenchCounters {

    /**
     * Cumulative counters, named as in {@code Stats.snapshot()} where they mean the same thing:
     * {@code user_bytes} (keys and values written by users), {@code wal_bytes}, {@code flush_bytes},
     * {@code compaction_written_bytes_l0} and {@code wal_syncs}. Missing counters count as 0.
     */
    Map<String, Long> counters();

    /** Waits until background work (flushes, compactions) has finished. */
    default void awaitIdle() throws Exception {}

    /** Writes in-memory state to the store's files, as {@code LsmStore.close} does with its memtable. */
    default void flush() throws Exception {}
}
