package io.github.surya_8143.lsmkv.testkit;

import io.github.surya_8143.lsmkv.env.DirLock;
import io.github.surya_8143.lsmkv.env.Env;
import io.github.surya_8143.lsmkv.env.NioEnv;
import io.github.surya_8143.lsmkv.env.RandomReadFile;
import io.github.surya_8143.lsmkv.env.SequentialFile;
import io.github.surya_8143.lsmkv.env.WritableFile;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

/**
 * An {@link Env} that simulates power loss and injects I/O errors, wrapping {@link NioEnv}.
 *
 * <p>A real power loss discards whatever is in the OS page cache. This env tracks, per file created
 * through it, how many bytes have been synced and whether the file's creation is durable (true after
 * {@link #syncDir} on its directory, as on Linux). {@link #simulatePowerLoss} then invalidates every
 * open handle, deletes files whose creation never became durable, and cuts the rest back to their
 * synced length, or to a random point in the unsynced tail, which produces torn records.
 *
 * <p>After a power loss the power stays off until the next {@link #lock} (the next store open is the
 * reboot): creating, deleting, renaming or truncating files fails, so a background thread of the
 * abandoned store can't change the disk between the loss and its {@code close()}.
 *
 * <p>{@code fakeSync} records syncs without calling {@code force()}, so tests can do thousands of
 * "durable" writes per second; the bookkeeping is what the simulation relies on.
 *
 * <p>Documented simplifications: renames, deletes and truncations are durable immediately; a cut
 * keeps a prefix of the unsynced bytes, whereas real write-back can persist later pages before
 * earlier ones (zero-filled tails are tested separately in {@code LogTest}).
 */
public final class FaultInjectionEnv implements Env {

    private final NioEnv delegate = NioEnv.INSTANCE;
    private final boolean fakeSync;
    private final Map<Path, FileState> files = new HashMap<>();
    private final List<Handle> openHandles = new ArrayList<>();
    private long writeBudget = Long.MAX_VALUE;
    private boolean failSyncs;
    private boolean poweredOff;
    private long syncCount;
    private String cutPowerAfterRenameTo;

    /** Durability bookkeeping for one file written through this env. */
    private static final class FileState {
        long length;
        long syncedLength;
        boolean creationDurable;
    }

    /** Something a power loss must invalidate. */
    private interface Handle {
        void invalidate() throws IOException;
    }

    /** Creates an env; with {@code fakeSync}, syncs are recorded but not performed. */
    public FaultInjectionEnv(boolean fakeSync) {
        this.fakeSync = fakeSync;
    }

    /** Makes appends fail once {@code bytes} more bytes have been written, writing the part that fits. */
    public synchronized void failAfterBytes(long bytes) {
        writeBudget = bytes;
    }

    /** Makes every sync fail (or succeed again). */
    public synchronized void failSyncs(boolean fail) {
        failSyncs = fail;
    }

    /** Removes all injected failures. */
    public synchronized void heal() {
        writeBudget = Long.MAX_VALUE;
        failSyncs = false;
    }

    /**
     * Cuts the power (keeping exactly the synced bytes) the moment a rename onto a file named
     * {@code fileName} completes, once: e.g. {@code "MANIFEST"} cuts it after a new MANIFEST takes
     * effect but before the directory sync that follows.
     */
    public synchronized void cutPowerAfterRenameTo(String fileName) {
        cutPowerAfterRenameTo = fileName;
    }

    /** Returns whether the power is off: after a simulated loss, until the next {@link #lock}. */
    public synchronized boolean poweredOff() {
        return poweredOff;
    }

    /** Returns how many file syncs have succeeded. */
    public synchronized long syncCount() {
        return syncCount;
    }

    /** Simulates power loss, keeping exactly the synced bytes of every file. */
    public void simulatePowerLoss() throws IOException {
        simulatePowerLoss(null);
    }

    /**
     * Simulates power loss. Every open handle becomes unusable, files whose creation wasn't made
     * durable disappear, and every other file is cut back to its synced length plus, when
     * {@code random} is given, a random number of its unsynced bytes. Afterwards every surviving file
     * counts as durable, and the power stays off until the next {@link #lock}.
     */
    public synchronized void simulatePowerLoss(SplittableRandom random) throws IOException {
        poweredOff = true;
        for (Handle handle : openHandles) {
            handle.invalidate();
        }
        openHandles.clear();
        for (Map.Entry<Path, FileState> e : files.entrySet()) {
            Path path = e.getKey();
            FileState state = e.getValue();
            if (!Files.exists(path)) {
                continue;
            }
            if (!state.creationDurable) {
                Files.delete(path);
                continue;
            }
            long unsynced = state.length - state.syncedLength;
            long keep = state.syncedLength + (random == null || unsynced == 0 ? 0 : random.nextLong(unsynced + 1));
            if (keep < Files.size(path)) {
                delegate.truncate(path, keep);
            }
        }
        files.clear();
    }

    @Override
    public synchronized WritableFile newWritableFile(Path path) throws IOException {
        checkPower();
        FileState previous = files.get(path);
        boolean entryAlreadyDurable = Files.exists(path) && (previous == null || previous.creationDurable);
        WritableFile file = delegate.newWritableFile(path);
        FileState state = new FileState();
        state.creationDurable = entryAlreadyDurable;
        files.put(path, state);
        TrackedFile tracked = new TrackedFile(file, state);
        openHandles.add(tracked);
        return tracked;
    }

    /**
     * Reopens a file for appending. A file this env hasn't seen since the last power loss counts as
     * fully synced and durably created, which is what surviving a power loss means.
     */
    @Override
    public synchronized WritableFile openAppendable(Path path) throws IOException {
        checkPower();
        WritableFile file = delegate.openAppendable(path);
        FileState state = files.get(path);
        if (state == null) {
            state = new FileState();
            state.length = file.size();
            state.syncedLength = file.size();
            state.creationDurable = true;
            files.put(path, state);
        }
        TrackedFile tracked = new TrackedFile(file, state);
        openHandles.add(tracked);
        return tracked;
    }

    @Override
    public RandomReadFile openRandomRead(Path path) throws IOException {
        return delegate.openRandomRead(path);
    }

    @Override
    public SequentialFile openSequential(Path path) throws IOException {
        return delegate.openSequential(path);
    }

    @Override
    public long size(Path path) throws IOException {
        return delegate.size(path);
    }

    @Override
    public boolean exists(Path path) {
        return delegate.exists(path);
    }

    @Override
    public List<Path> list(Path dir) throws IOException {
        return delegate.list(dir);
    }

    @Override
    public synchronized void delete(Path path) throws IOException {
        checkPower();
        delegate.delete(path);
        files.remove(path);
    }

    @Override
    public synchronized void rename(Path from, Path to) throws IOException {
        checkPower();
        delegate.rename(from, to);
        FileState state = files.remove(from);
        if (state == null) {
            files.remove(to);
        } else {
            state.creationDurable = true;
            files.put(to, state);
        }
        if (to.getFileName().toString().equals(cutPowerAfterRenameTo)) {
            cutPowerAfterRenameTo = null;
            simulatePowerLoss(null);
        }
    }

    @Override
    public void createDirs(Path dir) throws IOException {
        delegate.createDirs(dir);
    }

    @Override
    public synchronized void syncDir(Path dir) throws IOException {
        checkPower();
        if (!fakeSync) {
            delegate.syncDir(dir);
        }
        for (Map.Entry<Path, FileState> e : files.entrySet()) {
            if (dir.equals(e.getKey().getParent())) {
                e.getValue().creationDurable = true;
            }
        }
    }

    @Override
    public synchronized void truncate(Path path, long size) throws IOException {
        checkPower();
        delegate.truncate(path, size);
        FileState state = files.get(path);
        if (state != null) {
            state.length = Math.min(state.length, size);
            state.syncedLength = Math.min(state.syncedLength, size);
        }
    }

    @Override
    public synchronized DirLock lock(Path path) throws IOException {
        poweredOff = false;
        DirLock lock = delegate.lock(path);
        TrackedLock tracked = new TrackedLock(lock);
        openHandles.add(tracked);
        return tracked;
    }

    private void checkPower() throws IOException {
        if (poweredOff) {
            throw new IOException("the power is off (simulated power loss)");
        }
    }

    /** A writable file whose appends and syncs update the bookkeeping. */
    private final class TrackedFile implements WritableFile, Handle {
        private final WritableFile file;
        private final FileState state;
        private boolean dead;

        TrackedFile(WritableFile file, FileState state) {
            this.file = file;
            this.state = state;
        }

        @Override
        public void append(byte[] data, int offset, int length) throws IOException {
            synchronized (FaultInjectionEnv.this) {
                checkAlive();
                if (writeBudget < length) {
                    int partial = (int) writeBudget;
                    file.append(data, offset, partial);
                    state.length += partial;
                    writeBudget = 0;
                    throw new IOException("injected write failure");
                }
                file.append(data, offset, length);
                state.length += length;
                if (writeBudget != Long.MAX_VALUE) {
                    writeBudget -= length;
                }
            }
        }

        @Override
        public void sync() throws IOException {
            synchronized (FaultInjectionEnv.this) {
                checkAlive();
                if (failSyncs) {
                    throw new IOException("injected sync failure");
                }
                if (!fakeSync) {
                    file.sync();
                }
                state.syncedLength = state.length;
                syncCount++;
            }
        }

        @Override
        public long size() {
            return file.size();
        }

        @Override
        public void close() throws IOException {
            synchronized (FaultInjectionEnv.this) {
                if (!dead) {
                    dead = true;
                    openHandles.remove(this);
                    file.close();
                }
            }
        }

        @Override
        public void invalidate() throws IOException {
            if (!dead) {
                dead = true;
                file.close();
            }
        }

        private void checkAlive() throws IOException {
            if (dead) {
                throw new IOException("file handle lost in a simulated power loss");
            }
        }
    }

    /** A directory lock that a simulated power loss releases, as the OS would after a reboot. */
    private final class TrackedLock implements DirLock, Handle {
        private final DirLock lock;
        private boolean released;

        TrackedLock(DirLock lock) {
            this.lock = lock;
        }

        @Override
        public Path path() {
            return lock.path();
        }

        @Override
        public void close() throws IOException {
            synchronized (FaultInjectionEnv.this) {
                if (!released) {
                    released = true;
                    openHandles.remove(this);
                    lock.close();
                }
            }
        }

        @Override
        public void invalidate() throws IOException {
            if (!released) {
                released = true;
                lock.close();
            }
        }
    }
}
