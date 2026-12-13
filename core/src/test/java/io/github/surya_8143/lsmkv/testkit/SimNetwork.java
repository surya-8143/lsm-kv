package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.raft.RaftMessage;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.Predicate;

/**
 * A simulated network for {@link SimCluster}: every message is delayed by a whole number of steps,
 * and, when faults are on, may be dropped, duplicated or overtaken by later ones. A partition splits
 * the nodes into two sides; a message whose endpoints are on different sides when it would be
 * delivered is lost. All randomness comes from one seeded generator, so a run replays exactly.
 */
public final class SimNetwork {

    /** A message on the wire. {@code seq} orders messages sent in the same step. */
    private record InFlight(long deliverAt, long seq, RaftMessage message) {}

    private final SplittableRandom random;
    private final ArrayList<InFlight> inFlight = new ArrayList<>();
    private final Set<Integer> sideA = new HashSet<>();
    private boolean partitioned;
    private long now;
    private long seq;

    private int maxDelay = 1;
    private double dropRate;
    private double duplicateRate;
    private boolean randomOrder;

    private long sent;
    private long dropped;
    private long duplicated;

    public SimNetwork(SplittableRandom random) {
        this.random = random;
    }

    /**
     * Turns faults on or off: up to {@code maxDelay} steps of delay, a {@code dropRate} chance of losing
     * a message and a {@code duplicateRate} chance of delivering it twice, and delivery in random order
     * among due messages. With faults off, messages arrive one step later, in the order sent.
     */
    public void setFaults(boolean on, int maxDelay, double dropRate, double duplicateRate) {
        this.randomOrder = on;
        this.maxDelay = on ? maxDelay : 1;
        this.dropRate = on ? dropRate : 0;
        this.duplicateRate = on ? duplicateRate : 0;
    }

    /** Puts {@code m} on the wire, unless the dice drop it. */
    public void send(RaftMessage m) {
        sent++;
        if (dropRate > 0 && random.nextDouble() < dropRate) {
            dropped++;
            return;
        }
        enqueue(m);
        if (duplicateRate > 0 && random.nextDouble() < duplicateRate) {
            duplicated++;
            enqueue(m);
        }
    }

    private void enqueue(RaftMessage m) {
        long delay = maxDelay <= 1 ? 1 : 1 + random.nextInt(maxDelay);
        inFlight.add(new InFlight(now + delay, seq++, m));
    }

    /** Moves simulated time forward by one step. */
    public void advance() {
        now++;
    }

    /** The current step. */
    public long now() {
        return now;
    }

    /** Whether a message could be delivered now. */
    public boolean hasDue() {
        for (InFlight f : inFlight) {
            if (f.deliverAt() <= now) {
                return true;
            }
        }
        return false;
    }

    /** Whether any message is still on the wire. */
    public boolean isEmpty() {
        return inFlight.isEmpty();
    }

    /**
     * Takes one due message off the wire: a random one with faults on, else the oldest. Returns null if
     * none is due, or if the one taken crossed a partition (it is lost).
     */
    public RaftMessage takeDue() {
        int pick = -1;
        if (randomOrder) {
            int due = 0;
            for (InFlight f : inFlight) {
                if (f.deliverAt() <= now) {
                    due++;
                }
            }
            if (due == 0) {
                return null;
            }
            int target = random.nextInt(due);
            for (int i = 0; i < inFlight.size(); i++) {
                if (inFlight.get(i).deliverAt() <= now && target-- == 0) {
                    pick = i;
                    break;
                }
            }
        } else {
            for (int i = 0; i < inFlight.size(); i++) {
                InFlight f = inFlight.get(i);
                if (f.deliverAt() <= now && (pick < 0 || before(f, inFlight.get(pick)))) {
                    pick = i;
                }
            }
            if (pick < 0) {
                return null;
            }
        }
        RaftMessage m = inFlight.remove(pick).message();
        if (!connected(m.from(), m.to())) {
            dropped++;
            return null;
        }
        return m;
    }

    private static boolean before(InFlight a, InFlight b) {
        return a.deliverAt() < b.deliverAt() || (a.deliverAt() == b.deliverAt() && a.seq() < b.seq());
    }

    /**
     * Takes every in-flight message that {@code which} accepts, due or not, in the order sent, and
     * returns those that don't cross the partition. For scenario tests that steer messages by hand.
     */
    public List<RaftMessage> takeWhere(Predicate<RaftMessage> which) {
        List<InFlight> taken = new ArrayList<>();
        inFlight.removeIf(f -> which.test(f.message()) && taken.add(f));
        taken.sort((a, b) -> before(a, b) ? -1 : before(b, a) ? 1 : 0);
        List<RaftMessage> out = new ArrayList<>();
        for (InFlight f : taken) {
            if (connected(f.message().from(), f.message().to())) {
                out.add(f.message());
            } else {
                dropped++;
            }
        }
        return out;
    }

    /** Drops every in-flight message that {@code which} accepts; returns how many. */
    public int dropWhere(Predicate<RaftMessage> which) {
        int before = inFlight.size();
        inFlight.removeIf(f -> which.test(f.message()));
        dropped += before - inFlight.size();
        return before - inFlight.size();
    }

    /** Splits the nodes: {@code side} on one side, everyone else on the other. */
    public void partition(Set<Integer> side) {
        sideA.clear();
        sideA.addAll(side);
        partitioned = true;
    }

    /** Removes the partition. */
    public void heal() {
        sideA.clear();
        partitioned = false;
    }

    /** Whether a partition is in place. */
    public boolean isPartitioned() {
        return partitioned;
    }

    /** Whether {@code a} and {@code b} can talk now. */
    public boolean connected(int a, int b) {
        return !partitioned || sideA.contains(a) == sideA.contains(b);
    }

    /** A one-line summary of the traffic so far. */
    public String stats() {
        return "sent %d, dropped %d, duplicated %d, in flight %d".formatted(sent, dropped, duplicated, inFlight.size());
    }
}
