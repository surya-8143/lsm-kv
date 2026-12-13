package io.github.surya_8143.lsmkv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.surya_8143.lsmkv.CorruptionException;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntries;
import io.github.surya_8143.lsmkv.raft.RaftMessage.AppendEntriesResp;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVote;
import io.github.surya_8143.lsmkv.raft.RaftMessage.RequestVoteResp;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class MessageCodecTest {

    @Test
    void theFormatIsATypedHeaderThenTheFields() {
        byte[] vote = MessageCodec.encode(new RequestVote(7, 1, 2, 300, 6, true));
        ByteBuffer expected = ByteBuffer.allocate(1 + 8 + 4 + 4 + 8 + 8 + 1)
                .put((byte) 1).putLong(7).putInt(1).putInt(2).putLong(300).putLong(6).put((byte) 1);
        assertThat(vote).isEqualTo(expected.array());

        byte[] append = MessageCodec.encode(new AppendEntries(3, 1, 2, 10, 2,
                List.of(new LogEntry(11, 3, new byte[] {'x', 'y'}), LogEntry.noop(12, 3)), 9, 5));
        ByteBuffer expectedAppend = ByteBuffer.allocate(17 + 36 + 11 + 9)
                .put((byte) 3).putLong(3).putInt(1).putInt(2)
                .putLong(10).putLong(2).putLong(9).putLong(5).putInt(2)
                .putLong(3).put((byte) 2).put((byte) 'x').put((byte) 'y')
                .putLong(3).put((byte) 0);
        assertThat(append).as("entries carry no index: they follow prevIndex").isEqualTo(expectedAppend.array());
    }

    @Test
    void randomMessagesRoundTrip() throws CorruptionException {
        SplittableRandom random = new SplittableRandom(11);
        for (int i = 0; i < 2_000; i++) {
            RaftMessage m = randomMessage(random);
            assertThat(MessageCodec.decode(MessageCodec.encode(m))).as("%s", m).isEqualTo(m);
        }
    }

    @Test
    void entriesThatDontFollowPrevIndexAreRefused() {
        AppendEntries gap = new AppendEntries(2, 1, 2, 5, 1, List.of(new LogEntry(7, 2, new byte[] {1})), 0, 0);
        assertThatThrownBy(() -> MessageCodec.encode(gap)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void everyTruncationIsCorruption() {
        byte[] good = MessageCodec.encode(new AppendEntries(3, 1, 2, 10, 2,
                List.of(new LogEntry(11, 3, new byte[300]), new LogEntry(12, 3, new byte[] {9})), 9, 5));
        for (int n = 0; n < good.length; n++) {
            byte[] cut = Arrays.copyOf(good, n);
            assertThatThrownBy(() -> MessageCodec.decode(cut)).as("%d of %d bytes", n, good.length)
                    .isInstanceOf(CorruptionException.class);
        }
        assertThatThrownBy(() -> MessageCodec.decode(Arrays.copyOf(good, good.length + 1)))
                .as("a trailing byte").isInstanceOf(CorruptionException.class);
    }

    @Test
    void malformedFieldsAreCorruption() {
        byte[] vote = MessageCodec.encode(new RequestVote(7, 1, 2, 300, 6, true));
        assertCorrupt(with(vote, 0, (byte) 9), "unknown type");
        assertCorrupt(with(vote, vote.length - 1, (byte) 2), "boolean byte 2");
        assertCorrupt(withLong(vote, 1, -1), "negative term");
        assertCorrupt(withInt(vote, 9, -5), "negative from");
        assertCorrupt(withLong(vote, 17, Long.MIN_VALUE), "negative lastIndex");

        byte[] append = MessageCodec.encode(new AppendEntries(3, 1, 2, 10, 2,
                List.of(new LogEntry(11, 3, new byte[] {1})), 9, 5));
        assertCorrupt(withInt(append, 49, 0x7FFF_FFFF), "an entry count the bytes can't hold");
        assertCorrupt(withLong(append, 53, 0), "an entry with term 0");
        assertCorrupt(with(append, 61, (byte) 0x7F), "an entry length past the end");
        assertCorrupt(withLong(append, 17, Long.MAX_VALUE), "indexes that overflow");
    }

    private static void assertCorrupt(byte[] bytes, String what) {
        assertThatThrownBy(() -> MessageCodec.decode(bytes)).as(what).isInstanceOf(CorruptionException.class);
    }

    private static byte[] with(byte[] bytes, int at, byte value) {
        byte[] copy = bytes.clone();
        copy[at] = value;
        return copy;
    }

    private static byte[] withLong(byte[] bytes, int at, long value) {
        byte[] copy = bytes.clone();
        ByteBuffer.wrap(copy).putLong(at, value);
        return copy;
    }

    private static byte[] withInt(byte[] bytes, int at, int value) {
        byte[] copy = bytes.clone();
        ByteBuffer.wrap(copy).putInt(at, value);
        return copy;
    }

    static RaftMessage randomMessage(SplittableRandom random) {
        long term = random.nextLong(0, 1L << 40);
        int from = random.nextInt(0, 7);
        int to = random.nextInt(0, 7);
        return switch (random.nextInt(4)) {
            case 0 -> new RequestVote(term, from, to, random.nextLong(0, Long.MAX_VALUE), random.nextLong(0, 1000),
                    random.nextBoolean());
            case 1 -> new RequestVoteResp(term, from, to, random.nextBoolean(), random.nextBoolean());
            case 2 -> {
                long prev = random.nextLong(0, 1L << 50);
                List<LogEntry> entries = new ArrayList<>();
                for (int i = random.nextInt(5) == 0 ? random.nextInt(200) : random.nextInt(4); i > 0; i--) {
                    byte[] command = new byte[random.nextInt(8) == 0 ? random.nextInt(20_000) : random.nextInt(30)];
                    random.nextBytes(command);
                    entries.add(new LogEntry(prev + 1 + entries.size(), random.nextLong(1, 1000), command));
                }
                yield new AppendEntries(term, from, to, prev, prev == 0 ? 0 : random.nextLong(1, 1000), entries,
                        random.nextLong(0, prev + 1), random.nextLong());
            }
            default -> new AppendEntriesResp(term, from, to, random.nextBoolean(), random.nextLong(0, Long.MAX_VALUE),
                    random.nextLong(0, Long.MAX_VALUE), random.nextLong(0, Long.MAX_VALUE),
                    random.nextLong(0, Long.MAX_VALUE), random.nextLong());
        };
    }
}
