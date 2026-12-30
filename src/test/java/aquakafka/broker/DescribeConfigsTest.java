package aquakafka.broker;

import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.TopicNames;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.storage.LogConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 기대값은 Kafka 4.3.0 에 같은 요청을 보내 확인한 응답 */
class DescribeConfigsTest {

    private static final byte TOPIC = 2;
    private static final byte BROKER = 4;

    @TempDir
    private Path data;
    private Node node;

    private void open(Map<String, String> given) throws IOException {
        node = new Node(new Node.Config(data, null, "127.0.0.1", 9092, true,
                ClusterConfig.standalone(1, "127.0.0.1", 9092, 1), LogConfig.DEFAULT, GroupConfig.DEFAULT, given));
        node.start();
        node.ready().join();
        node.createTopic("t", 1);
    }

    @AfterEach
    void close() {
        node.close();
    }

    /** @param keys 물어볼 설정 - null 이면 전부 */
    private static Struct resource(byte type, String name, List<String> keys) {
        return new Struct().set(RESOURCE_TYPE, type).set(RESOURCE_NAME, name).set(CONFIGURATION_KEYS, keys);
    }

    private List<Struct> describe(boolean documentation, Struct... resources) {
        return node.broker().handle(new RequestHeader(Api.DESCRIBE_CONFIGS, 4, 1, ""), new Struct()
                .set(RESOURCES, List.of(resources)).set(INCLUDE_SYNONYMS, true)
                .set(INCLUDE_DOCUMENTATION, documentation), "/127.0.0.1", positions -> { }).join().structs(RESULTS);
    }

    private Struct config(String topic, String key) {
        return describe(false, resource(TOPIC, topic, List.of(key))).getFirst().structs(CONFIGS).getFirst();
    }

    /** "값 출처 [이름=값 출처, ...]" */
    private String text(String topic, String key) {
        Struct config = config(topic, key);
        return config.string(VALUE) + " " + config.int8(CONFIG_SOURCE) + " " + config.structs(SYNONYMS).stream()
                .map(from -> from.string(NAME) + "=" + from.string(VALUE) + " " + from.int8(SOURCE)).toList();
    }

    /** "오류 문구" */
    private List<String> errors(Struct... resources) {
        return describe(false, resources).stream().map(result -> ErrorCode.of(result.int16(ERROR_CODE)) + " "
                + result.string(ERROR_MESSAGE)).toList();
    }

    @Test
    void 정하지_않은_설정은_기본값() throws IOException {
        open(Map.of());
        List<Struct> all = describe(false, resource(TOPIC, "t", null)).getFirst().structs(CONFIGS);
        assertEquals(33, all.size());
        assertTrue(all.stream().allMatch(config -> config.int8(CONFIG_SOURCE) == 5));
        assertEquals("1073741824 5 [log.segment.bytes=1073741824 5]", text("t", "segment.bytes"));
        // 기본값은 시간 단위의 다른 설정에
        assertEquals("604800000 5 []", text("t", "retention.ms"));
        assertEquals("false 5 []", text("t", "remote.storage.enable"));
    }

    @Test
    void 브로커에_정한_값이_먼저() throws IOException {
        open(Map.of("log.segment.bytes", "2000000", "log.retention.ms", "-1", "log.roll.ms", "7200000"));
        assertEquals("2000000 4 [log.segment.bytes=2000000 4, log.segment.bytes=1073741824 5]",
                text("t", "segment.bytes"));
        assertEquals("-1 4 [log.retention.ms=-1 4, log.retention.hours=168 5]", text("t", "retention.ms"));
        assertEquals("7200000 4 [log.roll.ms=7200000 4, log.roll.hours=168 5]", text("t", "segment.ms"));
    }

    @Test
    void 숫자는_다듬어서_출처는_적은_그대로() throws IOException {
        open(Map.of("log.flush.interval.ms", "+500", "log.flush.scheduler.interval.ms", "0100",
                "min.insync.replicas", "+2"));
        assertEquals("500 4 [log.flush.interval.ms=+500 4, log.flush.scheduler.interval.ms=0100 4,"
                + " log.flush.scheduler.interval.ms=9223372036854775807 5]", text("t", "flush.ms"));
        assertEquals("2 4 [min.insync.replicas=+2 4, min.insync.replicas=1 5]", text("t", "min.insync.replicas"));
    }

    @Test
    void 디스크에_쓰는_간격은_확인_간격을_물려받아도_기본값으로_표시() throws IOException {
        open(Map.of("log.flush.scheduler.interval.ms", "60000"));
        assertEquals("60000 5 []", text("t", "flush.ms"));
    }

    @Test
    void 그룹이_저장되는_토픽은_따로_정한_값() throws IOException {
        open(Map.of("log.segment.bytes", "2000000"));
        node.createTopic(TopicNames.CONSUMER_OFFSETS, 1);
        assertEquals("104857600 1 [segment.bytes=104857600 1, log.segment.bytes=2000000 4,"
                + " log.segment.bytes=1073741824 5]", text(TopicNames.CONSUMER_OFFSETS, "segment.bytes"));
        assertEquals("compact 1 [cleanup.policy=compact 1, log.cleanup.policy=delete 5]",
                text(TopicNames.CONSUMER_OFFSETS, "cleanup.policy"));
    }

    @Test
    void 물어본_설정만_모르는_이름은_무시() throws IOException {
        open(Map.of());
        List<Struct> results = describe(false, resource(TOPIC, "t", List.of("segment.ms", "no.such", "segment.ms")),
                resource(TOPIC, "t", List.of()));
        assertEquals(List.of("segment.ms"),
                results.getFirst().structs(CONFIGS).stream().map(config -> config.string(NAME)).toList());
        assertEquals(33, results.getLast().structs(CONFIGS).size());
    }

    @Test
    void 설명은_물어볼_때만() throws IOException {
        open(Map.of());
        assertNull(config("t", "segment.ms").string(DOCUMENTATION));
        assertTrue(describe(true, resource(TOPIC, "t", null)).getFirst().structs(CONFIGS).stream()
                .noneMatch(config -> config.string(DOCUMENTATION).isBlank()));
    }

    @Test
    void 거절_사유() throws IOException {
        open(Map.of());
        assertEquals(List.of("NONE null", "UNKNOWN_TOPIC_OR_PARTITION null",
                "INVALID_TOPIC_EXCEPTION Topic name is invalid: the empty string is not allowed",
                "INVALID_REQUEST Unsupported resource type: BROKER"),
                errors(resource(TOPIC, "t", null), resource(TOPIC, "none", null), resource(TOPIC, "", null),
                        resource(BROKER, "1", null)));
    }

    @Test
    void 모르는_종류가_섞이면_모두_거절() throws IOException {
        open(Map.of());
        assertEquals(2, Stream.of(errors(resource((byte) 9, "x", null), resource(TOPIC, "t", null)))
                .flatMap(List::stream).filter(error -> error.startsWith("INVALID_REQUEST This most likely")).count());
    }
}
