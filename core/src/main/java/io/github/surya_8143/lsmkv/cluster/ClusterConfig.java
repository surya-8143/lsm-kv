package io.github.surya_8143.lsmkv.cluster;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Who is in a cluster and which one this node is. Membership is static: every node starts with the
 * same list.
 *
 * @param id this node's id
 * @param members every node, this one included
 */
public record ClusterConfig(int id, List<Member> members) {

    /**
     * One node.
     *
     * @param host the address peers and clients reach it at
     * @param raftPort the port for Raft messages between nodes
     * @param clientPort the port for Redis clients
     */
    public record Member(int id, String host, int raftPort, int clientPort) {

        /** Validates the fields. */
        public Member {
            Objects.requireNonNull(host, "host");
            if (id < 0) {
                throw new IllegalArgumentException("node ids must not be negative: " + id);
            }
            if (host.isEmpty() || raftPort < 0 || raftPort > 65_535 || clientPort < 0 || clientPort > 65_535) {
                throw new IllegalArgumentException("bad address for node %d: %s:%d/%d".formatted(id, host, raftPort, clientPort));
            }
        }

        /** Where its Raft port is, unresolved: the transport looks the host up on each connect. */
        public InetSocketAddress raftAddress() {
            return InetSocketAddress.createUnresolved(host, raftPort);
        }

        /** {@code host:clientPort}, as a {@code -NOTLEADER} reply gives it. */
        public String clientAddress() {
            return host + ":" + clientPort;
        }
    }

    /** Validates the membership. */
    public ClusterConfig {
        members = List.copyOf(members);
        Set<Integer> ids = new HashSet<>();
        for (Member m : members) {
            if (!ids.add(m.id())) {
                throw new IllegalArgumentException("node " + m.id() + " is listed twice");
            }
        }
        if (!ids.contains(id)) {
            throw new IllegalArgumentException("node " + id + " is not in the member list " + ids);
        }
    }

    /** This node. */
    public Member self() {
        return member(id).orElseThrow();
    }

    /** The node with {@code id}, if it is a member. */
    public Optional<Member> member(int memberId) {
        return members.stream().filter(m -> m.id() == memberId).findFirst();
    }

    /** Every member's id. */
    public List<Integer> ids() {
        return members.stream().map(Member::id).toList();
    }

    /**
     * Parses {@code --peers}: {@code 1=127.0.0.1:7001/6381,2=127.0.0.1:7002/6382,...}, that is
     * {@code id=host:raftPort/clientPort} for every node, this one included.
     *
     * @throws IllegalArgumentException if the list is malformed or doesn't include {@code id}
     */
    public static ClusterConfig parse(int id, String peers) {
        List<Member> members = new ArrayList<>();
        for (String part : peers.split(",")) {
            String p = part.strip();
            int eq = p.indexOf('=');
            int colon = p.lastIndexOf(':');
            int slash = p.lastIndexOf('/');
            if (eq <= 0 || colon <= eq + 1 || slash <= colon + 1 || slash == p.length() - 1) {
                throw new IllegalArgumentException("--peers entries look like 1=127.0.0.1:7001/6381, not '" + p + "'");
            }
            try {
                members.add(new Member(Integer.parseInt(p.substring(0, eq)), p.substring(eq + 1, colon),
                        port(p.substring(colon + 1, slash)), port(p.substring(slash + 1))));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("bad number in --peers entry '" + p + "'", e);
            }
        }
        return new ClusterConfig(id, members);
    }

    private static int port(String text) {
        int port = Integer.parseInt(text);
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("ports must be between 1 and 65535, not " + port);
        }
        return port;
    }
}
