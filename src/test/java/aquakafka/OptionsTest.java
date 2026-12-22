package aquakafka;

import aquakafka.broker.Topics;
import aquakafka.group.GroupConfig;
import aquakafka.storage.MetadataLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
    void 토픽_옵션_여러_개(@TempDir Path data) throws IOException {
        Options options = Options.parse("--topic", "orders:3", "--num-partitions", "2", "--topic", "logs");
        for (int start = 0; start < 2; start++) {
            // 두 번째는 재시작 - 이미 있는 토픽은 그대로
            try (Topics topics = options.openTopics(MetadataLog.open(data))) {
                assertEquals(List.of("logs:2", "orders:3"), topics.all().stream()
                        .map(topic -> topic.name() + ":" + topic.partitions().size()).toList());
            }
        }
    }

    @Test
    void 잘못된_값은_거절(@TempDir Path data) throws IOException {
        for (String[] args : new String[][] {
                {"--nope"}, {"--port"}, {"--port", "70000"}, {"--port", "x"}, {"--topic", "a:0"},
                {"--topic", "a", "--topic", "a:2"}, {"--auto-create-topics-enable", "yes"}, {"--bind", "0.0.0.0"},
                {"--log-segment-bytes", "1048575"}, {"--log-retention-ms", "0"}, {"--log-retention-bytes", "-2"},
                {"--offsets-topic-num-partitions", "0"}, {"--offsets-retention-minutes", "0"},
                {"--group-initial-rebalance-delay-ms", "-1"}, {"--group-max-size", "0"},
                // 기본 최소값 6초보다 짧은 최대값
                {"--group-max-session-timeout-ms", "5999"}}) {
            assertThrows(Options.Invalid.class, () -> Options.parse(args), String.join(" ", args));
        }
        try (MetadataLog metadata = MetadataLog.open(data)) {
            assertThrows(Options.Invalid.class, () -> Options.parse("--topic", "a b").openTopics(metadata));
        }
    }
}
