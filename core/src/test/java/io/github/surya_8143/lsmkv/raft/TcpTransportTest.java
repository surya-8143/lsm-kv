package io.github.surya_8143.lsmkv.raft;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntries;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVote;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(120)
class TcpTransportTest {

    private static final InetSocketAddress ANY_PORT = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

    private final List<AutoCloseable> open = new ArrayList<>();

    @AfterEach
    void closeAll() throws Exception {
        for (AutoCloseable c : open.reversed()) {
            c.close();
        }
    }

    private TcpTransport bind(int id) throws IOException {
        return bind(id, ANY_PORT, Duration.ofSeconds(5));
    }

    private TcpTransport bind(int id, InetSocketAddress address, Duration stall) throws IOException {
        TcpTransport t = TcpTransport.bind(id, address, stall);
        open.add(t);
        return t;
    }

    private static RaftMessage vote(int from, int to, long term) {
        return new RequestVote(term, from, to, term * 10, term, false);
    }

    private static AppendEntries append(int from, int to, long prev, int bytes) {
        return new AppendEntries(1, from, to, prev, prev == 0 ? 0 : 1, List.of(new LogEntry(prev + 1, 1, new byte[bytes])),
                0, 0);
    }

    @Test
    void messagesFlowBothWaysInOrder() throws Exception {
        TcpTransport t1 = bind(1);
        TcpTransport t2 = bind(2);
        t1.addPeer(2, t2.localAddress());
        t2.addPeer(1, t1.localAddress());
        BlockingQueue<RaftMessage> at1 = new LinkedBlockingQueue<>();
        BlockingQueue<RaftMessage> at2 = new LinkedBlockingQueue<>();
        t1.start(at1::add);
        t2.start(at2::add);
        for (int i = 1; i <= 500; i++) {
            t1.send(i % 2 == 0 ? vote(1, 2, i) : append(1, 2, i, i % 7 == 0 ? 100_000 : 10));
            t2.send(vote(2, 1, i));
        }
        for (int i = 1; i <= 500; i++) {
            RaftMessage m = at2.poll(10, SECONDS);
            assertThat(m).isEqualTo(i % 2 == 0 ? vote(1, 2, i) : append(1, 2, i, i % 7 == 0 ? 100_000 : 10));
            assertThat(at1.poll(10, SECONDS)).isEqualTo(vote(2, 1, i));
        }
        assertThat(t1.dropped()).isZero();
        assertThat(t2.dropped()).isZero();
    }

    @Test
    void aPeerThatRestartsReceivesAgainOnceItIsBack() throws Exception {
        TcpTransport t1 = bind(1);
        TcpTransport t2 = bind(2);
        InetSocketAddress address2 = t2.localAddress();
        t1.addPeer(2, address2);
        t2.addPeer(1, t1.localAddress());
        t1.start(m -> { });
        BlockingQueue<RaftMessage> before = new LinkedBlockingQueue<>();
        t2.start(before::add);
        t1.send(vote(1, 2, 1));
        assertThat(before.poll(10, SECONDS)).isEqualTo(vote(1, 2, 1));

        t2.close();
        for (int i = 0; i < 20; i++) {
            t1.send(vote(1, 2, 2));
            Thread.sleep(5);
        }
        assertThat(t1.dropped()).as("sent while the peer was down").isPositive();

        TcpTransport t2again = bind(2, address2, Duration.ofSeconds(5));
        t2again.addPeer(1, t1.localAddress());
        BlockingQueue<RaftMessage> after = new LinkedBlockingQueue<>();
        t2again.start(after::add);
        await(() -> {
            t1.send(vote(1, 2, 3));
            return after.stream().anyMatch(m -> m.term() == 3);
        }, "a message through the new connection");
    }

    @Test
    void sendingNeverBlocksAndAPeerThatStopsReadingIsReconnected() throws Exception {
        AtomicInteger accepted = new AtomicInteger();
        List<Socket> held = new ArrayList<>();
        ServerSocket deaf = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        open.add(deaf);
        Thread acceptor = new Thread(() -> {
            try {
                while (true) {
                    Socket s = deaf.accept(); // and never read from it
                    synchronized (held) {
                        held.add(s);
                    }
                    accepted.incrementAndGet();
                }
            } catch (IOException closed) {
                // The test is over.
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
        open.add(() -> {
            synchronized (held) {
                for (Socket s : held) {
                    s.close();
                }
            }
        });

        TcpTransport t1 = bind(1, ANY_PORT, Duration.ofMillis(300));
        t1.addPeer(2, (InetSocketAddress) deaf.getLocalSocketAddress());
        t1.start(m -> { });
        // Preemptive, so a send that blocks fails the test instead of hanging it.
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            for (int i = 0; i < 20_000; i++) {
                t1.send(append(1, 2, i, 16 * 1024));
            }
        }, "20,000 sends to a peer that doesn't read");
        assertThat(t1.dropped()).as("the queue filled up").isPositive();
        await(() -> {
            t1.send(append(1, 2, 0, 16 * 1024));
            return accepted.get() >= 2;
        }, "a second connection after the first stalled");
    }

    @Test
    void aMalformedFrameClosesOnlyThatConnection() throws Exception {
        TcpTransport t1 = bind(1);
        TcpTransport t2 = bind(2);
        t1.addPeer(2, t2.localAddress());
        t2.addPeer(1, t1.localAddress());
        BlockingQueue<RaftMessage> at2 = new LinkedBlockingQueue<>();
        t1.start(m -> { });
        t2.start(at2::add);

        assertClosedAfter(t2, out -> out.writeInt(0x7FFF_FFFF), "a frame over the limit");
        assertClosedAfter(t2, out -> out.writeInt(TcpTransport.MAX_FRAME_BYTES + 1),
                "a frame just over the limit, small enough to allocate");
        assertClosedAfter(t2, out -> {
            out.writeInt(3);
            out.write(new byte[] {9, 9, 9});
        }, "a payload that isn't a message");

        t1.send(vote(1, 2, 5));
        assertThat(at2.poll(10, SECONDS)).isEqualTo(vote(1, 2, 5));
    }

    @Test
    void messagesForAnotherNodeOrFromAStrangerAreDropped() throws Exception {
        TcpTransport t2 = bind(2);
        t2.addPeer(1, new InetSocketAddress(InetAddress.getLoopbackAddress(), 1));
        BlockingQueue<RaftMessage> at2 = new LinkedBlockingQueue<>();
        t2.start(at2::add);
        try (Socket s = new Socket(InetAddress.getLoopbackAddress(), t2.localAddress().getPort())) {
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            for (RaftMessage m : List.of(vote(1, 3, 1), vote(9, 2, 2), vote(1, 2, 3))) {
                byte[] payload = MessageCodec.encode(m);
                out.writeInt(payload.length);
                out.write(payload);
            }
            out.flush();
            assertThat(at2.poll(10, SECONDS)).as("only the third: from a peer, for this node").isEqualTo(vote(1, 2, 3));
        }
        assertThat(at2).isEmpty();
        assertThat(t2.dropped()).isZero();
        t2.send(vote(2, 7, 1));
        t2.send(vote(3, 1, 1));
        assertThat(t2.dropped()).as("an unknown peer, and a message not from this node").isEqualTo(2);
    }

    @Test
    void closeStopsEveryThread() throws Exception {
        TcpTransport t1 = bind(1);
        TcpTransport t2 = bind(2);
        t1.addPeer(2, t2.localAddress());
        t2.addPeer(1, t1.localAddress());
        BlockingQueue<RaftMessage> at2 = new LinkedBlockingQueue<>();
        t1.start(m -> { });
        t2.start(at2::add);
        t1.send(vote(1, 2, 1));
        assertThat(at2.poll(10, SECONDS)).isNotNull();
        t1.close();
        t2.close();
        assertThat(Thread.getAllStackTraces().keySet().stream().map(Thread::getName)
                .filter(n -> n.startsWith("raft-1-") || n.startsWith("raft-2-"))).isEmpty();
        t1.send(vote(1, 2, 2));
        assertThat(t1.dropped()).isEqualTo(1);
    }

    private interface Writes {
        void to(DataOutputStream out) throws IOException;
    }

    private static void assertClosedAfter(TcpTransport t, Writes writes, String what) throws IOException {
        try (Socket s = new Socket(InetAddress.getLoopbackAddress(), t.localAddress().getPort())) {
            s.setSoTimeout(5_000);
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            writes.to(out);
            out.flush();
            InputStream in = s.getInputStream();
            int read;
            try {
                read = in.read();
            } catch (java.net.SocketException reset) {
                read = -1;
            }
            assertThat(read).as("the transport closes the connection after %s", what).isEqualTo(-1);
        }
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }
}
