/**
 * Raft consensus, written from scratch after the Raft paper (Ongaro and Ousterhout, 2014) and in the
 * style of etcd/raft.
 *
 * <p>{@link io.github.surya_8143.lsmkv.raft.RaftCore} is the whole protocol as a pure state machine:
 * one thread, no clocks, no I/O, and randomness from an injected seeded generator. Time advances only
 * through {@code tick()}, messages arrive through {@code step()}, and everything the core wants done
 * comes out of {@code ready()}: state to persist, messages to send, entries to apply. A runtime (or the
 * test simulator) persists, then sends, then applies, and calls {@code advance()}. Because nothing
 * else happens inside, a seeded simulation replays exactly.
 */
package io.github.surya_8143.lsmkv.raft;
