package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.WritableFile;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An env that can hold back or fail the creation of table files, to control background flushes and
 * compactions from a test: {@link #closeGate()} makes every new {@code .sst} wait until
 * {@link #openGate()}; {@link #failTables(boolean)} makes creating one throw.
 */
public final class TableGateEnv extends ForwardingEnv {

    private volatile CountDownLatch gate;
    private volatile boolean failTables;
    private final AtomicInteger waiting = new AtomicInteger();
    private final AtomicInteger passesLeft = new AtomicInteger();

    /** Makes table creation block until {@link #openGate()}. */
    public void closeGate() {
        closeGateAfter(0);
    }

    /** Lets {@code tables} more tables be created, then blocks the rest until {@link #openGate()}. */
    public void closeGateAfter(int tables) {
        passesLeft.set(tables);
        gate = new CountDownLatch(1);
    }

    /** Lets blocked and future table creations through. */
    public void openGate() {
        CountDownLatch g = gate;
        gate = null;
        if (g != null) {
            g.countDown();
        }
    }

    /** Returns how many threads are blocked at the gate. */
    public int waitingAtGate() {
        return waiting.get();
    }

    /** Makes creating a table fail with an {@link IOException} (or succeed again). */
    public void failTables(boolean fail) {
        failTables = fail;
    }

    @Override
    public WritableFile newWritableFile(Path path) throws IOException {
        if (path.getFileName().toString().endsWith(".sst")) {
            if (failTables) {
                throw new IOException("injected table write failure");
            }
            CountDownLatch g = gate;
            if (g != null && passesLeft.getAndDecrement() <= 0) {
                waiting.incrementAndGet();
                try {
                    if (!g.await(30, TimeUnit.SECONDS)) {
                        throw new IOException("gate was never opened");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                } finally {
                    waiting.decrementAndGet();
                }
            }
        }
        return delegate.newWritableFile(path);
    }
}
