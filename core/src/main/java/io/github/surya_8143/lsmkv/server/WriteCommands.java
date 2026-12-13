package io.github.surya_8143.lsmkv.server;

import io.github.surya_8143.lsmkv.KvStore;
import io.github.surya_8143.lsmkv.WriteBatch;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * The commands that change the store: {@code SET k v [NX|XX]}, {@code DEL k...} and
 * {@code MSET k v [k v ...]}.
 *
 * <p>A single node runs them directly. In a cluster, the leader checks them and replicates them
 * through Raft, and every node runs them as it applies its log. Both paths come through here, so a
 * command means the same thing in both modes. Running one is deterministic: the same command on the
 * same store contents gives the same effects and the same reply on every node.
 */
public final class WriteCommands {

    private static final byte[] OK = "+OK\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] NULL = "$-1\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_NAME_IN_ERROR = 128;

    private WriteCommands() {}

    /**
     * A write command's effects and reply.
     *
     * @param batch what to write, atomically; empty if the command changes nothing
     * @param reply the RESP-encoded reply
     */
    public record Effect(WriteBatch batch, byte[] reply) {}

    /** Whether {@code name} is {@code SET}, {@code DEL} or {@code MSET}, in any case. */
    public static boolean isWrite(byte[] name) {
        String n = upper(name);
        return n.equals("SET") || n.equals("DEL") || n.equals("MSET");
    }

    /**
     * Checks a command's name, arity and options. In a cluster, keys starting with a zero byte are
     * refused too: they are reserved for the node's own bookkeeping.
     *
     * @return null if the command can run, else the error reply's text, such as {@code "ERR syntax error"}
     */
    public static String check(byte[][] args, boolean cluster) {
        String name = upper(args[0]);
        int firstKey = 1;
        int keyStep = 1;
        switch (name) {
            case "SET" -> {
                if (args.length < 3) {
                    return wrongArity(args);
                }
                String error = setOptions(args, null);
                if (error != null) {
                    return error;
                }
                keyStep = args.length;
            }
            case "DEL" -> {
                if (args.length < 2) {
                    return wrongArity(args);
                }
            }
            case "MSET" -> {
                if (args.length < 3 || args.length % 2 == 0) {
                    return wrongArity(args);
                }
                keyStep = 2;
            }
            default -> {
                return "ERR '" + printable(args[0]) + "' is not a write command";
            }
        }
        if (cluster) {
            for (int i = firstKey; i < args.length; i += keyStep) {
                if (args[i].length > 0 && args[i][0] == 0) {
                    return "ERR keys starting with a zero byte are reserved in cluster mode";
                }
            }
        }
        return null;
    }

    /**
     * Runs a command that {@link #check} accepted, against the store's current contents.
     *
     * @throws IllegalArgumentException if {@code args} isn't a checked write command
     */
    public static Effect run(KvStore store, byte[][] args) throws IOException {
        WriteBatch batch = new WriteBatch();
        switch (upper(args[0])) {
            case "SET" -> {
                boolean[] nxXx = new boolean[2];
                if (setOptions(args, nxXx) != null) {
                    throw new IllegalArgumentException("SET with bad options");
                }
                boolean nx = nxXx[0];
                boolean xx = nxXx[1];
                if ((nx || xx) && (store.get(args[1]) != null) == nx) {
                    return new Effect(batch, NULL);
                }
                batch.put(args[1], args[2]);
                return new Effect(batch, OK);
            }
            case "DEL" -> {
                Set<ByteBuffer> seen = new HashSet<>();
                for (int i = 1; i < args.length; i++) {
                    if (seen.add(ByteBuffer.wrap(args[i])) && store.get(args[i]) != null) {
                        batch.delete(args[i]);
                    }
                }
                return new Effect(batch, (":" + batch.count() + "\r\n").getBytes(StandardCharsets.US_ASCII));
            }
            case "MSET" -> {
                for (int i = 1; i < args.length; i += 2) {
                    batch.put(args[i], args[i + 1]);
                }
                return new Effect(batch, OK);
            }
            default -> throw new IllegalArgumentException("not a write command: " + printable(args[0]));
        }
    }

    /** An error reply: {@code -message}, with CR and LF replaced by spaces. */
    public static byte[] error(String message) {
        return ("-" + message.replace('\r', ' ').replace('\n', ' ') + "\r\n").getBytes(StandardCharsets.UTF_8);
    }

    /** Parses SET's options into {@code nxXx} (if given); returns an error's text, or null. */
    private static String setOptions(byte[][] args, boolean[] nxXx) {
        boolean nx = false;
        boolean xx = false;
        for (int i = 3; i < args.length; i++) {
            switch (upper(args[i])) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "EX", "PX", "EXAT", "PXAT", "KEEPTTL" -> {
                    return "ERR TTL not supported";
                }
                default -> {
                    return "ERR syntax error";
                }
            }
        }
        if (nx && xx) {
            return "ERR syntax error";
        }
        if (nxXx != null) {
            nxXx[0] = nx;
            nxXx[1] = xx;
        }
        return null;
    }

    private static String wrongArity(byte[][] args) {
        return "ERR wrong number of arguments for '" + upper(args[0]).toLowerCase(Locale.ROOT) + "' command";
    }

    private static String upper(byte[] arg) {
        return arg.length > 16 ? "" : new String(arg, StandardCharsets.ISO_8859_1).toUpperCase(Locale.ROOT);
    }

    private static String printable(byte[] arg) {
        int n = Math.min(arg.length, MAX_NAME_IN_ERROR);
        String s = new String(arg, 0, n, StandardCharsets.ISO_8859_1);
        return n < arg.length ? s + "..." : s;
    }
}
