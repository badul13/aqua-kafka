package aquakafka.broker;

import aquakafka.cluster.TopicNames;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.LogConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 기대값은 Kafka 4.3.0 에 같은 요청을 보내 확인한 응답 */
class BrokerTest {

    @TempDir
    private Path data;
    private Node node;
    private Topics topics;
    private Broker broker;

    @BeforeEach
    void open() throws IOException {
        open(true);
    }

    private void open(boolean autoCreate) throws IOException {
        node = Nodes.start(data, 2, autoCreate, LogConfig.DEFAULT, GroupConfig.DEFAULT);
        topics = node.topics();
        broker = node.broker();
    }

    @AfterEach
    void close() {
        node.close();
    }

    private static Struct topic(String name, int partitions, int replicas) {
        return new Struct().set(NAME, name).set(NUM_PARTITIONS, partitions)
                .set(REPLICATION_FACTOR, (short) replicas).set(ASSIGNMENTS, List.of()).set(CONFIGS, List.of());
    }

    private static Struct assigned(String name, List<Map.Entry<Integer, List<Integer>>> plan) {
        List<Struct> assignments = new ArrayList<>();
        plan.forEach(p -> assignments.add(new Struct().set(PARTITION_INDEX, p.getKey())
                .set(BROKER_IDS, p.getValue())));
        return topic(name, -1, -1).set(ASSIGNMENTS, assignments);
    }

    private List<Struct> create(boolean validateOnly, Struct... requested) {
        return broker.handle(new RequestHeader(Api.CREATE_TOPICS, 7, 1, ""), new Struct()
                .set(TOPICS, List.of(requested)).set(VALIDATE_ONLY, validateOnly), "/127.0.0.1", positions -> { })
                .join().structs(TOPICS);
    }

    private void assertRejected(ErrorCode error, String message, Struct requested) {
        Struct result = create(false, requested).getFirst();
        assertEquals(error, ErrorCode.of(result.int16(ERROR_CODE)));
        assertEquals(message, result.string(ERROR_MESSAGE));
    }

    /** @param added 새 파티션마다 사본을 둘 브로커 - null 이면 자동 */
    private static Struct grown(String name, int count, List<List<Integer>> added) {
        return new Struct().set(NAME, name).set(COUNT, count).set(ASSIGNMENTS, added == null ? null
                : added.stream().map(brokers -> new Struct().set(BROKER_IDS, brokers)).toList());
    }

    private List<Struct> addPartitions(boolean validateOnly, Struct... requested) {
        return broker.handle(new RequestHeader(Api.CREATE_PARTITIONS, 3, 1, ""), new Struct()
                .set(TOPICS, List.of(requested)).set(VALIDATE_ONLY, validateOnly), "/127.0.0.1", positions -> { })
                .join().structs(RESULTS);
    }

    private void assertNotGrown(ErrorCode error, String message, Struct requested) {
        Struct result = addPartitions(false, requested).getFirst();
        assertEquals(error, ErrorCode.of(result.int16(ERROR_CODE)));
        assertEquals(message, result.string(ERROR_MESSAGE));
    }

    private List<Struct> delete(Struct... requested) {
        return broker.handle(new RequestHeader(Api.DELETE_TOPICS, 6, 1, ""), new Struct()
                .set(TOPICS, List.of(requested)), "/127.0.0.1", positions -> { }).join().structs(RESPONSES);
    }

    private UUID idOf(String name) {
        return topics.get(name).orElseThrow().id();
    }

    /** "이름 오류 문구" */
    private static List<String> texts(List<Struct> deleted) {
        return deleted.stream().map(result -> result.string(NAME) + " " + ErrorCode.of(result.int16(ERROR_CODE)) + " "
                + result.string(ERROR_MESSAGE)).toList();
    }

    private int partitions(String name) {
        return topics.get(name).orElseThrow().partitions().size();
    }

    private static Struct ask(String name, UUID id) {
        return new Struct().set(NAME, name).set(TOPIC_ID, id);
    }

    private static Struct metadata(Broker broker, int version, boolean create, List<Struct> requested) {
        return broker.handle(new RequestHeader(Api.METADATA, version, 1, ""), new Struct().set(TOPICS, requested)
                .set(ALLOW_AUTO_TOPIC_CREATION, create).set(INCLUDE_TOPIC_AUTHORIZED_OPERATIONS, false)
                .set(INCLUDE_CLUSTER_AUTHORIZED_OPERATIONS, false), "/127.0.0.1", positions -> { }).join();
    }

    private static List<String> names(Struct response) {
        return response.structs(TOPICS).stream().map(topic -> topic.string(NAME)).toList();
    }

    @Test
    void 토픽_생성과_목록() {
        Struct created = create(false, topic("orders", 3, 1)).getFirst();
        assertEquals(0, created.int16(ERROR_CODE));
        assertEquals(3, created.int32(NUM_PARTITIONS));
        assertEquals(3, topics.get("orders").orElseThrow().partitions().size());
        assertEquals(List.of("orders"), names(metadata(broker, 12, false, null)));
    }

    @Test
    void 기본값은_브로커_설정의_파티션_수() {
        create(false, topic("t", -1, -1));
        assertEquals(2, topics.get("t").orElseThrow().partitions().size());
    }

    @Test
    void 검사만_하면_만들지_않음() {
        assertEquals(0, create(true, topic("t", 1, 1)).getFirst().int16(ERROR_CODE));
        assertFalse(topics.contains("t"));
    }

    @Test
    void 생성_거절_사유() {
        create(false, topic("a.b", 1, 1));
        assertRejected(ErrorCode.TOPIC_ALREADY_EXISTS, "Topic 'a.b' already exists.", topic("a.b", 1, 1));
        assertRejected(ErrorCode.INVALID_TOPIC_EXCEPTION, "Topic 'a_b' collides with existing topic: a.b",
                topic("a_b", 1, 1));
        assertRejected(ErrorCode.INVALID_TOPIC_EXCEPTION, "Topic name is invalid: the empty string is not allowed",
                topic("", 1, 1));
        assertRejected(ErrorCode.INVALID_PARTITIONS, "Number of partitions was set to an invalid non-positive value.",
                topic("t", 0, 1));
        assertRejected(ErrorCode.INVALID_REPLICATION_FACTOR,
                "Replication factor must be larger than 0, or -1 to use the default value.", topic("t", 1, 0));
        assertRejected(ErrorCode.INVALID_REPLICATION_FACTOR, "Unable to replicate the partition 3 time(s): The target"
                + " replication factor of 3 cannot be reached because only 1 broker(s) are registered or some brokers"
                + " have all their log directories cordoned.", topic("t", 1, 3));
        assertRejected(ErrorCode.INVALID_CONFIG, "Unknown topic config name: no.such", topic("t", 1, 1)
                .set(CONFIGS, List.of(new Struct().set(NAME, "no.such").set(VALUE, "1"))));
        assertRejected(ErrorCode.INVALID_REQUEST, "Creation of internal topic __cluster_metadata is prohibited.",
                topic("__cluster_metadata", 1, 1));
        assertEquals(List.of("a.b"), topics.all().stream().map(Topic::name).toList());
    }

    @Test
    void 같은_이름을_동시에_만들면_하나만_성공() throws Exception {
        try (ExecutorService threads = Executors.newFixedThreadPool(8)) {
            for (int round = 0; round < 200; round++) {
                String name = "t" + round;
                Callable<Integer> task = () -> create(false, topic(name, 50, 1)).getFirst().int16(ERROR_CODE);
                int created = 0;
                for (Future<Integer> result : threads.invokeAll(Collections.nCopies(8, task))) {
                    created += result.get() == 0 ? 1 : 0;
                }
                assertEquals(1, created, name);
            }
        }
    }

    @Test
    void 이름_길이_경계() {
        assertTrue(TopicNames.problem("x".repeat(249)).isEmpty());
        assertTrue(TopicNames.problem("x".repeat(250)).isPresent());
        assertTrue(TopicNames.problem("한글").isPresent());
    }

    @Test
    void 수동_배치() {
        assertEquals(0, create(false, assigned("ok", List.of(Map.entry(1, List.of(1)), Map.entry(0, List.of(1)))))
                .getFirst().int16(ERROR_CODE));
        assertEquals(2, topics.get("ok").orElseThrow().partitions().size());
        assertRejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                "partitions should be a consecutive 0-based integer sequence",
                assigned("t", List.of(Map.entry(0, List.of(1)), Map.entry(2, List.of(1)))));
        assertRejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                "The manual partition assignment includes broker 9, but no such broker is registered.",
                assigned("t", List.of(Map.entry(0, List.of(9)))));
    }

    @Test
    void 중복_이름은_둘_다_거절하고_나머지는_생성() {
        List<Struct> results = create(false, topic("dup", 1, 1), topic("dup", 1, 1), topic("other", 1, 1));
        assertEquals(List.of("other", "dup"), results.stream().map(r -> r.string(NAME)).toList());
        assertFalse(topics.contains("dup"));
        assertTrue(topics.contains("other"));
    }

    @Test
    void 파티션_합계_만_개_초과는_요청_전체_거절() {
        List<Struct> results = create(false, topic("big", 10_001, 1), topic("small", 1, 1));
        results.forEach(result -> assertEquals(ErrorCode.POLICY_VIOLATION.code(), result.int16(ERROR_CODE)));
        assertFalse(topics.contains("small"));
    }

    @Test
    void 파티션을_늘려도_있던_파티션은_그대로() throws IOException {
        create(false, topic("t", 2, 1));
        Topic before = topics.get("t").orElseThrow();
        assertEquals(0, addPartitions(false, grown("t", 5, null)).getFirst().int16(ERROR_CODE));
        Topic after = topics.get("t").orElseThrow();
        assertEquals(before.id(), after.id());
        assertEquals(List.of(0, 1, 2, 3, 4), after.partitions().stream().map(Topic.Partition::index).toList());
        assertTrue(after.partitions().stream().allMatch(Topic.Partition::leading));
        close();
        open(true);
        assertEquals(5, partitions("t"));
    }

    @Test
    void 파티션_추가_거절_사유() {
        create(false, topic("t", 2, 1));
        assertNotGrown(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null, grown("none", 3, null));
        assertNotGrown(ErrorCode.INVALID_PARTITIONS, "Topic already has 2 partition(s).", grown("t", 2, null));
        assertNotGrown(ErrorCode.INVALID_PARTITIONS,
                "The topic t currently has 2 partition(s); 1 would not be an increase.", grown("t", 1, null));
        assertNotGrown(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "Attempted to add 2 additional partition(s), but only 1"
                + " assignment(s) were specified.", grown("t", 4, List.of(List.of(1))));
        assertNotGrown(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                "The manual partition assignment includes broker 9, but no such broker is registered.",
                grown("t", 3, List.of(List.of(9))));
        assertEquals(2, partitions("t"));
        assertEquals(0, addPartitions(false, grown("t", 4, List.of(List.of(1), List.of(1)))).getFirst()
                .int16(ERROR_CODE));
        assertEquals(4, partitions("t"));
    }

    @Test
    void 파티션_추가도_검사만_가능하고_중복_이름은_둘_다_거절() {
        create(false, topic("a", 1, 1), topic("b", 1, 1));
        assertEquals(0, addPartitions(true, grown("a", 3, null)).getFirst().int16(ERROR_CODE));
        assertEquals(1, partitions("a"));
        List<Struct> results = addPartitions(false, grown("a", 3, null), grown("a", 4, null), grown("b", 2, null));
        assertEquals(List.of("a", "b"), results.stream().map(result -> result.string(NAME)).toList());
        assertEquals("Duplicate topic name.", results.getFirst().string(ERROR_MESSAGE));
        assertEquals(List.of(1, 2), List.of(partitions("a"), partitions("b")));
    }

    @Test
    void 토픽_삭제는_이름이나_번호로() throws IOException {
        create(false, topic("a", 2, 1), topic("b", 1, 1), topic("c", 1, 1));
        UUID a = idOf("a");
        List<Struct> deleted = delete(ask("b", Uuids.ZERO), ask(null, a));
        assertEquals(List.of("a NONE null", "b NONE null"), texts(deleted));
        assertEquals(a, deleted.getFirst().uuid(TOPIC_ID));
        assertEquals(List.of("c"), names(metadata(broker, 12, false, null)));
        create(false, topic("a", 1, 1));
        assertFalse(a.equals(idOf("a")));
        close();
        open(true);
        assertEquals(List.of("a", "c"), topics.all().stream().map(Topic::name).toList());
        assertEquals(1, partitions("a"));
    }

    @Test
    void 삭제_거절_사유() {
        create(false, topic("t", 1, 1), topic("other", 1, 1));
        UUID t = idOf("t");
        assertEquals(List.of("null INVALID_REQUEST Neither topic name nor id were specified.",
                "t INVALID_REQUEST You may not specify both topic name and topic id."),
                texts(delete(ask(null, Uuids.ZERO), ask("t", t))));
        assertEquals(List.of("null INVALID_REQUEST Duplicate topic id.", "other INVALID_REQUEST Duplicate topic name."),
                texts(delete(ask(null, t), ask("other", Uuids.ZERO), ask(null, t), ask("other", Uuids.ZERO))));
        assertEquals(List.of("null UNKNOWN_TOPIC_ID This server does not host this topic ID.",
                "none UNKNOWN_TOPIC_OR_PARTITION This server does not host this topic-partition."),
                texts(delete(ask(null, UUID.randomUUID()), ask("none", Uuids.ZERO))));
        assertEquals(List.of("t INVALID_REQUEST The provided topic name maps to an ID that was already supplied."),
                texts(delete(ask(null, t), ask("t", Uuids.ZERO))));
        assertEquals(List.of("other", "t"), topics.all().stream().map(Topic::name).toList());
    }

    @Test
    void 자동_생성은_첫_응답에_없음_다음부터_있음() {
        List<Struct> request = List.of(ask("auto", Uuids.ZERO));
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(),
                metadata(broker, 12, true, request).structs(TOPICS).getFirst().int16(ERROR_CODE));
        while (!topics.contains("auto")) {
            Thread.onSpinWait();
        }
        assertEquals(0, metadata(broker, 12, true, request).structs(TOPICS).getFirst().int16(ERROR_CODE));
    }

    @Test
    void 자동_생성은_브로커와_요청이_모두_허용할_때만() throws IOException {
        metadata(broker, 12, false, List.of(ask("b", Uuids.ZERO)));
        close();
        open(false);
        metadata(broker, 12, true, List.of(ask("a", Uuids.ZERO)));
        create(false, topic("last", 1, 1));
        assertEquals(List.of("last"), topics.all().stream().map(Topic::name).toList());
    }

    @Test
    void v0_은_빈_목록이_전체_v1_부터는_null_이_전체() {
        create(false, topic("t", 1, 1));
        assertEquals(List.of("t"), names(metadata(broker, 0, false, List.of())));
        assertEquals(List.of(), names(metadata(broker, 1, false, List.of())));
        assertEquals(List.of("t"), names(metadata(broker, 1, false, null)));
    }

    @Test
    void 토픽_번호_조회는_v12_부터() {
        create(false, topic("t", 1, 1));
        List<Struct> request = List.of(ask(null, topics.get("t").orElseThrow().id()), ask(null, UUID.randomUUID()));
        List<Struct> found = metadata(broker, 12, false, request).structs(TOPICS);
        assertEquals("t", found.getFirst().string(NAME));
        assertEquals(ErrorCode.UNKNOWN_TOPIC_ID.code(), found.getLast().int16(ERROR_CODE));
        assertEquals(ErrorCode.INVALID_REQUEST.code(),
                metadata(broker, 10, false, request).structs(TOPICS).getFirst().int16(ERROR_CODE));
    }

    @Test
    void 모르는_ApiVersions_버전에는_자기_범위만() {
        Struct response = broker.handle(new RequestHeader(Api.API_VERSIONS, 99, 1, ""), null, "/127.0.0.1",
                positions -> { }).join();
        assertEquals(ErrorCode.UNSUPPORTED_VERSION.code(), response.int16(ERROR_CODE));
        assertEquals(1, response.structs(API_KEYS).size());
        assertEquals(18, response.structs(API_KEYS).getFirst().int16(API_KEY));
    }

    @Test
    void 토픽_번호_표기는_22글자이고_빼기로_시작하지_않음() {
        for (int i = 0; i < 1000; i++) {
            String text = Uuids.text(Uuids.random());
            assertEquals(22, text.length());
            assertFalse(text.startsWith("-"));
        }
    }
}
