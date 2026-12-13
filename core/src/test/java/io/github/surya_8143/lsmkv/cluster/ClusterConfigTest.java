package io.github.surya_8143.lsmkv.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class ClusterConfigTest {

    @Test
    void parsesThePeerList() {
        ClusterConfig c = ClusterConfig.parse(2, "1=127.0.0.1:7001/6381, 2=127.0.0.1:7002/6382,3=node3.local:7003/6383");
        assertThat(c.id()).isEqualTo(2);
        assertThat(c.ids()).containsExactly(1, 2, 3);
        assertThat(c.self()).isEqualTo(new ClusterConfig.Member(2, "127.0.0.1", 7002, 6382));
        assertThat(c.member(3).orElseThrow().clientAddress()).isEqualTo("node3.local:6383");
        assertThat(c.member(3).orElseThrow().raftAddress()).as("not looked up yet")
                .satisfies(a -> assertThat(a.isUnresolved()).isTrue())
                .satisfies(a -> assertThat(a.getHostString()).isEqualTo("node3.local"))
                .satisfies(a -> assertThat(a.getPort()).isEqualTo(7003));
        assertThat(c.member(4)).isEmpty();
    }

    @Test
    void refusesMalformedLists() {
        for (String bad : List.of("", "1=127.0.0.1:7001", "1=127.0.0.1/6381", "x=127.0.0.1:7001/6381",
                "1=127.0.0.1:7001/", "1=:7001/6381", "=127.0.0.1:7001/6381", "1=127.0.0.1:0/6381",
                "1=127.0.0.1:7001/70000", "1=127.0.0.1:seven/6381")) {
            assertThatThrownBy(() -> ClusterConfig.parse(1, bad)).as("'%s'", bad)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void thisNodeMustBeAMemberAndIdsUnique() {
        assertThatThrownBy(() -> ClusterConfig.parse(4, "1=h:1/2,2=h:3/4"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("not in the member list");
        assertThatThrownBy(() -> ClusterConfig.parse(1, "1=h:1/2,1=h:3/4"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("listed twice");
        assertThatThrownBy(() -> new ClusterConfig.Member(-1, "h", 1, 2)).isInstanceOf(IllegalArgumentException.class);
    }
}
