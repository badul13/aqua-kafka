package aquakafka.observe;

import aquakafka.broker.Broker;
import aquakafka.broker.Node;
import aquakafka.broker.Nodes;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.LogConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

class NarrationTest {

    @TempDir
    private Path data;
    private Node node;
    private Broker broker;
    /** 마지막 응답 */
    private Struct response;

    @BeforeEach
    void open() throws IOException {
        node = Nodes.start(data, 1, false, LogConfig.DEFAULT, new GroupConfig(1, 0, 1, 60_000, 10, 60_000, 60_000));
        broker = node.broker();
    }

    @AfterEach
    void close() {
        node.close();
    }

    private Narration tell(Api api, int version, Struct request) {
        RequestHeader header = new RequestHeader(api, version, 1, "");
        response = broker.handle(header, request, "/127.0.0.1", positions -> { }).join();
        return Narration.of(header, request, response, false, node.topics()::nameOf);
    }

    private Narration create(boolean check, String... names) {
        return tell(Api.CREATE_TOPICS, 7, new Struct().set(VALIDATE_ONLY, check)
                .set(TOPICS, Stream.of(names).map(name -> new Struct().set(NAME, name).set(NUM_PARTITIONS, 2)
                        .set(REPLICATION_FACTOR, (short) 1).set(ASSIGNMENTS, List.of())
                        .set(CONFIGS, List.of())).toList()));
    }

    private Narration find(int version, List<String> names) {
        return tell(Api.METADATA, version, new Struct().set(ALLOW_AUTO_TOPIC_CREATION, false)
                .set(INCLUDE_TOPIC_AUTHORIZED_OPERATIONS, false).set(INCLUDE_CLUSTER_AUTHORIZED_OPERATIONS, false)
                .set(TOPICS, names == null ? null : names.stream()
                        .map(name -> new Struct().set(NAME, name).set(TOPIC_ID, Uuids.ZERO)).toList()));
    }

    @Test
    void 토픽_생성() {
        assertEquals(new Narration("생성 가능 여부 확인", "가능 · 파티션 2개", List.of("a"), false, false), create(true, "a"));
        assertEquals(new Narration("토픽 생성", "완료 · 파티션 2개", List.of("a"), false, false), create(false, "a"));
        assertEquals(new Narration("토픽 생성", "이미 있는 토픽", List.of("a"), false, true), create(false, "a"));
        assertEquals(new Narration("토픽 2개 생성", "1개 완료 · 1개 거절", List.of("a", "b"), false, true), create(false, "a", "b"));
        assertEquals(new Narration("토픽 0개 생성", "대상 없음", List.of(), false, false), create(false));
    }

    private Narration grow(boolean check, int count, String... names) {
        return tell(Api.CREATE_PARTITIONS, 3, new Struct().set(VALIDATE_ONLY, check).set(TOPICS, Stream.of(names)
                .map(name -> new Struct().set(NAME, name).set(COUNT, count).set(ASSIGNMENTS, null)).toList()));
    }

    @Test
    void 파티션_추가() {
        create(false, "a", "b");
        assertEquals(new Narration("파티션 추가 가능 여부 확인", "가능 · 파티션 3개", List.of("a"), false, false), grow(true, 3, "a"));
        assertEquals(new Narration("파티션 추가", "완료 · 파티션 3개", List.of("a"), false, false), grow(false, 3, "a"));
        assertEquals(new Narration("파티션 추가", "잘못된 파티션 수", List.of("a"), false, true), grow(false, 3, "a"));
        assertEquals(new Narration("토픽 2개 파티션 추가", "1개 완료 · 1개 거절", List.of("a", "b"), false, true),
                grow(false, 3, "a", "b"));
    }

    private Narration delete(String... names) {
        return tell(Api.DELETE_TOPICS, 6, new Struct().set(TOPICS, Stream.of(names)
                .map(name -> new Struct().set(NAME, name).set(TOPIC_ID, Uuids.ZERO)).toList()));
    }

    @Test
    void 토픽_삭제() {
        create(false, "a", "b");
        assertEquals(new Narration("토픽 삭제", "완료", List.of("a"), false, false), delete("a"));
        assertEquals(new Narration("토픽 삭제", "없는 토픽", List.of("a"), false, true), delete("a"));
        assertEquals(new Narration("토픽 2개 삭제", "1개 완료 · 1개 거절", List.of("a", "b"), false, true), delete("a", "b"));
    }

    @Test
    void 토픽_조회() {
        create(false, "a", "b");
        assertEquals(new Narration("전체 토픽 조회", "토픽 2개", List.of(), true, false), find(12, null));
        assertEquals(new Narration("전체 토픽 조회", "토픽 2개", List.of(), true, false), find(0, List.of()));
        assertEquals(new Narration("브로커 위치 조회", "브로커 1대", List.of(), false, false), find(12, List.of()));
        assertEquals(new Narration("토픽 조회", "파티션 2개", List.of("a"), false, false), find(12, List.of("a")));
        assertEquals(new Narration("토픽 조회", "없는 토픽", List.of("c"), false, true), find(12, List.of("c")));
        assertEquals(new Narration("토픽 2개 조회", "모두 있음", List.of("a", "b"), false, false), find(12, List.of("a", "b")));
        assertEquals(new Narration("토픽 2개 조회", "1개 조회 실패", List.of("a", "c"), false, true), find(12, List.of("a", "c")));
    }

    private static Narration told(String question, String answer, String... topics) {
        return new Narration(question, answer, "g", List.of(topics), false, false);
    }

    private static Narration refused(String question, String answer, String... topics) {
        return new Narration(question, answer, "g", List.of(topics), false, true);
    }

    private Narration find(String... groups) {
        return tell(Api.FIND_COORDINATOR, 4,
                new Struct().set(KEY_TYPE, (byte) 0).set(COORDINATOR_KEYS, List.of(groups)));
    }

    /** 그룹을 저장할 토픽이 생길 때까지 */
    private void waitForCoordinator() throws InterruptedException {
        while (!node.topics().contains("__consumer_offsets")) {
            Thread.sleep(5);
        }
        Nodes.awaitGroups(node);
    }

    private static Struct member(String id, int generation) {
        return new Struct().set(GROUP_ID, "g").set(MEMBER_ID, id).set(GENERATION_ID, generation)
                .set(GROUP_INSTANCE_ID, null);
    }

    /** ConsumerProtocol 의 구독과 배정 - 토픽 a 하나, 배정이면 파티션 0 과 1 */
    private static ByteBuffer consumerProtocol(boolean assignment) {
        ByteBuffer out = ByteBuffer.allocate(64).putShort((short) 0).putInt(1).putShort((short) 1).put((byte) 'a');
        return (assignment ? out.putInt(2).putInt(1).putInt(0) : out).putInt(-1).flip();
    }

    private static Struct join(String memberId) {
        return member(memberId, -1).set(SESSION_TIMEOUT_MS, 60_000).set(REBALANCE_TIMEOUT_MS, 60_000)
                .set(PROTOCOL_TYPE, "consumer").set(REASON, null).set(PROTOCOLS, List.of(
                        new Struct().set(NAME, "range").set(PROTOCOL_METADATA, consumerProtocol(false))));
    }

    private static Struct sync(String memberId, int generation, List<Struct> assignments) {
        return member(memberId, generation).set(PROTOCOL_TYPE, "consumer").set(PROTOCOL_NAME, "range")
                .set(ASSIGNMENTS, assignments);
    }

    private static Struct commit(String memberId, int generation, String topic, int... partitions) {
        return new Struct().set(GROUP_ID, "g").set(GENERATION_ID_OR_MEMBER_EPOCH, generation).set(MEMBER_ID, memberId)
                .set(GROUP_INSTANCE_ID, null).set(RETENTION_TIME_MS, -1L)
                .set(TOPICS, List.of(new Struct().set(NAME, topic).set(TOPIC_ID, Uuids.ZERO).set(PARTITIONS,
                        IntStream.of(partitions).mapToObj(partition -> new Struct().set(PARTITION_INDEX, partition)
                                .set(COMMITTED_OFFSET, 15L).set(COMMITTED_LEADER_EPOCH, -1)
                                .set(COMMITTED_METADATA, "")).toList())));
    }

    private static Struct saved(String topic, Integer... partitions) {
        return new Struct().set(REQUIRE_STABLE, false).set(GROUPS, List.of(new Struct().set(GROUP_ID, "g")
                .set(MEMBER_ID, null).set(MEMBER_EPOCH, -1).set(TOPICS, List.of(new Struct().set(NAME, topic)
                        .set(TOPIC_ID, Uuids.ZERO).set(PARTITION_INDEXES, List.of(partitions))))));
    }

    @Test
    void 그룹_참가부터_탈퇴까지() throws InterruptedException {
        create(false, "a");
        assertEquals(refused("그룹 담당 브로커 조회", "담당 브로커 준비 중"), find("g"));
        waitForCoordinator();
        assertEquals(told("그룹 담당 브로커 조회", "브로커 1"), find("g"));
        assertEquals(told("그룹 참가", "멤버 번호 발급"), tell(Api.JOIN_GROUP, 9, join("")));
        String id = response.string(MEMBER_ID);
        assertEquals(told("그룹 참가", "세대 1 · 리더로 참가"), tell(Api.JOIN_GROUP, 9, join(id)));
        assertEquals(told("나눈 파티션 전달", "파티션 0, 1 담당", "a"), tell(Api.SYNC_GROUP, 5, sync(id, 1, List.of(
                new Struct().set(MEMBER_ID, id).set(ASSIGNMENT, consumerProtocol(true))))));
        assertEquals(told("맡을 파티션 조회", "파티션 0, 1 담당", "a"), tell(Api.SYNC_GROUP, 5, sync(id, 1, List.of())));
        assertEquals(told("그룹 연결 유지", "정상"), tell(Api.HEARTBEAT, 4, member(id, 1)));
        assertEquals(refused("그룹 연결 유지", "지난 세대"), tell(Api.HEARTBEAT, 4, member(id, 2)));

        // 새 멤버를 기다리는 동안
        CompletableFuture<Struct> waiting = broker.handle(new RequestHeader(Api.JOIN_GROUP, 3, 1, ""), join(""),
                "/127.0.0.1", positions -> { });
        assertEquals(told("그룹 연결 유지", "다시 나누는 중 · 재참가 필요"), tell(Api.HEARTBEAT, 4, member(id, 1)));
        Struct leave = new Struct().set(GROUP_ID, "g").set(MEMBERS, List.of(
                new Struct().set(MEMBER_ID, id).set(GROUP_INSTANCE_ID, null).set(REASON, null)));
        assertEquals(told("그룹 탈퇴", "완료"), tell(Api.LEAVE_GROUP, 5, leave));
        assertEquals(refused("그룹 탈퇴", "모르는 멤버"), tell(Api.LEAVE_GROUP, 5, leave));
        assertEquals(waiting.join().string(MEMBER_ID), waiting.join().string(LEADER_MEMBER));
    }

    @Test
    void 읽은_위치와_그룹_관리() throws InterruptedException {
        create(false, "a", "b");
        find("g");
        waitForCoordinator();
        assertEquals(told("읽은 위치 저장", "파티션 1 · 오프셋 15", "a"),
                tell(Api.OFFSET_COMMIT, 9, commit("", -1, "a", 1)));
        assertEquals(told("읽은 위치 저장", "파티션 2곳 완료", "b"),
                tell(Api.OFFSET_COMMIT, 9, commit("", -1, "b", 0, 1)));
        assertEquals(refused("읽은 위치 저장", "파티션 2곳 중 1곳 실패", "a"),
                tell(Api.OFFSET_COMMIT, 9, commit("", -1, "a", 1, 7)));
        assertEquals(refused("읽은 위치 저장", "모르는 멤버", "a"),
                tell(Api.OFFSET_COMMIT, 9, commit("x", 1, "a", 1)));
        assertEquals(told("읽은 위치 조회", "파티션 1 · 오프셋 15", "a"),
                tell(Api.OFFSET_FETCH, 9, saved("a", 1)));
        assertEquals(told("읽은 위치 조회", "파티션 2곳 중 1곳에 저장됨", "a"),
                tell(Api.OFFSET_FETCH, 9, saved("a", 0, 1)));
        assertEquals(told("읽은 위치 조회", "저장한 위치 없음", "a"),
                tell(Api.OFFSET_FETCH, 9, saved("a", 0)));

        Struct describe = new Struct().set(GROUP_IDS, List.of("g")).set(INCLUDE_AUTHORIZED_OPERATIONS, false);
        assertEquals(told("그룹 조회", "Empty · 멤버 0명"), tell(Api.DESCRIBE_GROUPS, 5, describe));
        assertEquals(new Narration("전체 그룹 조회", "그룹 1개", List.of(), false, false),
                tell(Api.LIST_GROUPS, 5, new Struct().set(STATES_FILTER, List.of()).set(TYPES_FILTER, List.of())));
        Struct delete = new Struct().set(GROUPS_NAMES, List.of("g"));
        assertEquals(told("그룹 삭제", "완료"), tell(Api.DELETE_GROUPS, 2, delete));
        assertEquals(refused("그룹 삭제", "없는 그룹"), tell(Api.DELETE_GROUPS, 2, delete));
        // v6 전에는 없는 그룹도 오류 없이 답함
        assertEquals(refused("그룹 조회", "없는 그룹"), tell(Api.DESCRIBE_GROUPS, 5, describe));
        assertEquals(refused("그룹 조회", "없는 그룹"), tell(Api.DESCRIBE_GROUPS, 6, describe));
    }

    private Narration epochs(int epoch, Integer... partitions) {
        return tell(Api.OFFSET_FOR_LEADER_EPOCH, 4, new Struct().set(REPLICA_ID, -1)
                .set(TOPICS, List.of(new Struct().set(TOPIC, "a").set(PARTITIONS, Stream.of(partitions)
                        .map(partition -> new Struct().set(PARTITION, partition).set(CURRENT_LEADER_EPOCH, -1)
                                .set(LEADER_EPOCH, epoch)).toList()))));
    }

    @Test
    void 리더_교체_지점_조회() {
        create(false, "a");
        assertEquals(new Narration("리더 교체 지점 조회", "파티션 1 · 오프셋 0 앞까지 같음", List.of("a"), false, false),
                epochs(0, 1));
        assertEquals(new Narration("리더 교체 지점 조회", "파티션 1 · 기록 없음", List.of("a"), false, false),
                epochs(3, 1));
        assertEquals(new Narration("리더 교체 지점 조회", "파티션 2곳 중 1곳 실패", List.of("a"), false, true),
                epochs(0, 1, 9));
    }

    private Narration configs(int type, String... names) {
        return tell(Api.DESCRIBE_CONFIGS, 4, new Struct().set(INCLUDE_SYNONYMS, false).set(INCLUDE_DOCUMENTATION, false)
                .set(RESOURCES, Stream.of(names).map(name -> new Struct().set(RESOURCE_TYPE, (byte) type)
                        .set(RESOURCE_NAME, name).set(CONFIGURATION_KEYS, null)).toList()));
    }

    @Test
    void 설정_조회() {
        create(false, "a", "b");
        assertEquals(new Narration("설정 조회", "설정 33개", List.of("a"), false, false), configs(2, "a"));
        assertEquals(new Narration("설정 조회", "없는 토픽", List.of("none"), false, true), configs(2, "none"));
        assertEquals(new Narration("설정 조회", "잘못된 요청", List.of(), false, true), configs(4, "1"));
        assertEquals(new Narration("설정 2곳 조회", "모두 있음", List.of("a", "b"), false, false), configs(2, "a", "b"));
        assertEquals(new Narration("설정 2곳 조회", "1개 조회 실패", List.of("a", "none"), false, true),
                configs(2, "a", "none"));
    }

    @Test
    void 지원_기능_확인과_처리_못_한_요청() {
        assertEquals(new Narration("지원 기능 확인", "22가지 지원", List.of(), false, false),
                tell(Api.API_VERSIONS, 0, new Struct()));
        assertEquals(new Narration("지원 기능 확인", "모르는 버전 · 낮은 버전 안내", List.of(), false, true),
                tell(Api.API_VERSIONS, 99, null));
        assertEquals(new Narration("DeleteTopics 요청", "처리 불가 · 접속 종료", List.of(), false, true),
                Narration.rejected(20));
        assertEquals("알 수 없는 요청", Narration.rejected(-1).question());
    }
}
