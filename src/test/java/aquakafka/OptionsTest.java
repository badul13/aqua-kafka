package aquakafka;

import aquakafka.broker.Node;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.group.GroupConfig;
import aquakafka.raft.Voter;
import aquakafka.storage.FlushConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OptionsTest {

    @Test
    void 기본값() {
        Options options = Options.parse();
        assertEquals(9092, options.port);
        assertEquals("127.0.0.1", options.advertisedHost);
    }

    @Test
    void 그룹_설정() {
        assertEquals(GroupConfig.DEFAULT, Options.parse().groupConfig());
        assertEquals(new GroupConfig(5, 500, 100, 200, 4, 120_000, 1000), Options.parse(
                "--offsets-topic-num-partitions", "5", "--group-initial-rebalance-delay-ms", "500",
                "--group-min-session-timeout-ms", "100", "--group-max-session-timeout-ms", "200",
                "--group-max-size", "4", "--offsets-retention-minutes", "2",
                "--offsets-retention-check-interval-ms", "1000").groupConfig());
    }

    @Test
    void 사본_설정() {
        assertEquals(ReplicationConfig.DEFAULT, replication());
        assertEquals(new ReplicationConfig(2, 1, 2, 5000, ReplicationConfig.FETCH_WAIT,
                        ReplicationConfig.FETCH_BACKOFF),
                replication("--default-replication-factor", "2", "--min-insync-replicas", "2",
                        "--replica-lag-time-max-ms", "5000"));
        // __consumer_offsets 는 브로커 수만큼, 많아도 셋
        assertEquals(2, replication("--controller-quorum-voters", "1@a:1,2@b:2").offsetsReplicas());
        assertEquals(3, replication("--controller-quorum-voters", "1@a:1,2@b:2,3@c:3,4@d:4").offsetsReplicas());
        assertEquals(1, replication("--controller-quorum-voters", "1@a:1,2@b:2",
                "--offsets-topic-replication-factor", "1").offsetsReplicas());
    }

    @Test
    void 리더를_되돌리는_간격() {
        assertEquals(300_000, Options.parse().nodeConfig(9092).cluster().balanceInterval());
        assertEquals(5000, Options.parse("--leader-imbalance-check-interval-seconds", "5").nodeConfig(9092).cluster()
                .balanceInterval());
    }

    @Test
    void 디스크에_쓰는_기준() {
        assertEquals(FlushConfig.DEFAULT, Options.parse().flushConfig());
        assertEquals(new FlushConfig(10, 500, 100), Options.parse("--log-flush-interval-messages", "10",
                "--log-flush-interval-ms", "500", "--log-flush-scheduler-interval-ms", "100").flushConfig());
        // 시간 기준을 안 정하면 확인할 때마다
        assertEquals(new FlushConfig(FlushConfig.NEVER, 100, 100),
                Options.parse("--log-flush-scheduler-interval-ms", "100").flushConfig());
    }

    @Test
    void 직접_정한_옵션은_Kafka_의_설정_이름으로() {
        assertEquals(Map.of(), Options.parse().nodeConfig(9092).given());
        assertEquals(Map.of("log.segment.bytes", "2000000", "min.insync.replicas", "2"), Options.parse(
                "--log-segment-bytes", "2000000", "--min-insync-replicas", "2", "--no-dashboard").nodeConfig(9092)
                .given());
    }

    private static ReplicationConfig replication(String... args) {
        return Options.parse(args).nodeConfig(9092).cluster().replication();
    }

    @Test
    void 토픽_옵션_여러_개(@TempDir Path data) throws IOException {
        Options options = Options.parse("--topic", "orders:3", "--num-partitions", "2", "--topic", "logs",
                "--log-dir", data.toString());
        for (int start = 0; start < 2; start++) {
            // 두 번째는 재시작 - 이미 있는 토픽은 그대로
            try (Node node = new Node(options.nodeConfig(9092))) {
                node.start();
                node.ready().join();
                options.topics.forEach(node::createTopic);
                assertEquals(List.of("logs:2", "orders:3"), node.topics().all().stream()
                        .map(topic -> topic.name() + ":" + topic.partitions().size()).toList());
            }
        }
    }

    @Test
    void 잘못된_값은_거절() {
        for (String[] args : new String[][] {
                {"--nope"}, {"--port"}, {"--port", "70000"}, {"--port", "x"}, {"--topic", "a:0"},
                {"--topic", "a", "--topic", "a:2"}, {"--topic", "a b"}, {"--topic", "__cluster_metadata"},
                {"--auto-create-topics-enable", "yes"}, {"--bind", "0.0.0.0"},
                {"--log-segment-bytes", "1048575"}, {"--log-retention-ms", "0"}, {"--log-retention-bytes", "-2"},
                {"--log-flush-interval-messages", "0"}, {"--log-flush-interval-ms", "-1"},
                {"--offsets-topic-num-partitions", "0"}, {"--offsets-retention-minutes", "0"},
                {"--group-initial-rebalance-delay-ms", "-1"}, {"--group-max-size", "0"},
                // 기본 최소값 6초보다 짧은 최대값
                {"--group-max-session-timeout-ms", "5999"},
                {"--controller-quorum-voters", "1@a"}, {"--controller-quorum-voters", "1@a:1,1@b:2"},
                // 자신(1)이 없음
                {"--controller-quorum-voters", "2@a:1,3@b:2"},
                {"--broker-session-timeout-ms", "2000"}, {"--leader-imbalance-check-interval-seconds", "0"},
                {"--default-replication-factor", "0"}, {"--min-insync-replicas", "0"},
                // 리더가 응답을 미루는 시간보다 짧음
                {"--replica-lag-time-max-ms", "499"}}) {
            assertThrows(Options.Invalid.class, () -> Options.parse(args), String.join(" ", args));
        }
    }

    @Test
    void 여러_대로_묶으면_나머지는_적힌_대로() {
        Options options = Options.parse("--node-id", "2", "--controller-quorum-voters", "3@c:9094,1@a:9092,2@b:9093");
        assertEquals(9093, options.port);
        assertEquals("b", options.advertisedHost);
        assertEquals(List.of(new Voter(1, "a", 9092), new Voter(2, "b", 9093), new Voter(3, "c", 9094)),
                options.nodeConfig(9093).cluster().voters());
        // 적은 순서가 달라도 같은 클러스터
        assertEquals(options.clusterId, Options.parse("--controller-quorum-voters", "1@a:9092,2@b:9093,3@c:9094")
                .clusterId);
        assertNotEquals(options.clusterId, Options.parse("--controller-quorum-voters", "1@a:9092").clusterId);
    }
}
