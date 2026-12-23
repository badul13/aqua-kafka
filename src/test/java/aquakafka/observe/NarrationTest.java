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
        return tell(Api.CREATE_TOPICS, 7, new Struct().set("ValidateOnly", check)
                .set("Topics", Stream.of(names).map(name -> new Struct().set("Name", name).set("NumPartitions", 2)
                        .set("ReplicationFactor", (short) 1).set("Assignments", List.of())
                        .set("Configs", List.of())).toList()));
    }

    private Narration find(int version, List<String> names) {
        return tell(Api.METADATA, version, new Struct().set("AllowAutoTopicCreation", false)
                .set("IncludeTopicAuthorizedOperations", false).set("IncludeClusterAuthorizedOperations", false)
                .set("Topics", names == null ? null : names.stream()
                        .map(name -> new Struct().set("Name", name).set("TopicId", Uuids.ZERO)).toList()));
    }

    @Test
    void 토픽_생성() {
        assertEquals(new Narration("생성 가능 여부 확인", "가능 · 파티션 2개", List.of("a"), false, false), create(true, "a"));
        assertEquals(new Narration("토픽 생성", "완료 · 파티션 2개", List.of("a"), false, false), create(false, "a"));
        assertEquals(new Narration("토픽 생성", "이미 있는 토픽", List.of("a"), false, true), create(false, "a"));
        assertEquals(new Narration("토픽 2개 생성", "1개 완료 · 1개 거절", List.of("a", "b"), false, true), create(false, "a", "b"));
        assertEquals(new Narration("토픽 0개 생성", "대상 없음", List.of(), false, false), create(false));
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
                new Struct().set("KeyType", (byte) 0).set("CoordinatorKeys", List.of(groups)));
    }

    /** 그룹을 저장할 토픽이 생길 때까지 */
    private void waitForCoordinator() throws InterruptedException {
        while (!node.topics().contains("__consumer_offsets")) {
            Thread.sleep(5);
        }
    }

    private static Struct member(String id, int generation) {
        return new Struct().set("GroupId", "g").set("MemberId", id).set("GenerationId", generation)
                .set("GroupInstanceId", null);
    }

    /** ConsumerProtocol 의 구독과 배정 - 토픽 a 하나, 배정이면 파티션 0 과 1 */
    private static ByteBuffer consumerProtocol(boolean assignment) {
        ByteBuffer out = ByteBuffer.allocate(64).putShort((short) 0).putInt(1).putShort((short) 1).put((byte) 'a');
        return (assignment ? out.putInt(2).putInt(1).putInt(0) : out).putInt(-1).flip();
    }

    private static Struct join(String memberId) {
        return member(memberId, -1).set("SessionTimeoutMs", 60_000).set("RebalanceTimeoutMs", 60_000)
                .set("ProtocolType", "consumer").set("Reason", null).set("Protocols", List.of(
                        new Struct().set("Name", "range").set("Metadata", consumerProtocol(false))));
    }

    private static Struct sync(String memberId, int generation, List<Struct> assignments) {
        return member(memberId, generation).set("ProtocolType", "consumer").set("ProtocolName", "range")
                .set("Assignments", assignments);
    }

    private static Struct commit(String memberId, int generation, String topic, int... partitions) {
        return new Struct().set("GroupId", "g").set("GenerationIdOrMemberEpoch", generation).set("MemberId", memberId)
                .set("GroupInstanceId", null).set("RetentionTimeMs", -1L)
                .set("Topics", List.of(new Struct().set("Name", topic).set("TopicId", Uuids.ZERO).set("Partitions",
                        IntStream.of(partitions).mapToObj(partition -> new Struct().set("PartitionIndex", partition)
                                .set("CommittedOffset", 15L).set("CommittedLeaderEpoch", -1)
                                .set("CommittedMetadata", "")).toList())));
    }

    private static Struct saved(String topic, Integer... partitions) {
        return new Struct().set("RequireStable", false).set("Groups", List.of(new Struct().set("GroupId", "g")
                .set("MemberId", null).set("MemberEpoch", -1).set("Topics", List.of(new Struct().set("Name", topic)
                        .set("TopicId", Uuids.ZERO).set("PartitionIndexes", List.of(partitions))))));
    }

    @Test
    void 그룹_참가부터_탈퇴까지() throws InterruptedException {
        create(false, "a");
        assertEquals(refused("그룹 담당 브로커 조회", "담당 브로커 준비 중"), find("g"));
        waitForCoordinator();
        assertEquals(told("그룹 담당 브로커 조회", "브로커 1"), find("g"));
        assertEquals(told("그룹 참가", "멤버 번호 발급"), tell(Api.JOIN_GROUP, 9, join("")));
        String id = response.string("MemberId");
        assertEquals(told("그룹 참가", "세대 1 · 리더로 참가"), tell(Api.JOIN_GROUP, 9, join(id)));
        assertEquals(told("나눈 파티션 전달", "파티션 0, 1 담당", "a"), tell(Api.SYNC_GROUP, 5, sync(id, 1, List.of(
                new Struct().set("MemberId", id).set("Assignment", consumerProtocol(true))))));
        assertEquals(told("맡을 파티션 조회", "파티션 0, 1 담당", "a"), tell(Api.SYNC_GROUP, 5, sync(id, 1, List.of())));
        assertEquals(told("그룹 연결 유지", "정상"), tell(Api.HEARTBEAT, 4, member(id, 1)));
        assertEquals(refused("그룹 연결 유지", "지난 세대"), tell(Api.HEARTBEAT, 4, member(id, 2)));

        // 새 멤버를 기다리는 동안
        CompletableFuture<Struct> waiting = broker.handle(new RequestHeader(Api.JOIN_GROUP, 3, 1, ""), join(""),
                "/127.0.0.1", positions -> { });
        assertEquals(told("그룹 연결 유지", "다시 나누는 중 · 재참가 필요"), tell(Api.HEARTBEAT, 4, member(id, 1)));
        Struct leave = new Struct().set("GroupId", "g").set("Members", List.of(
                new Struct().set("MemberId", id).set("GroupInstanceId", null).set("Reason", null)));
        assertEquals(told("그룹 탈퇴", "완료"), tell(Api.LEAVE_GROUP, 5, leave));
        assertEquals(refused("그룹 탈퇴", "모르는 멤버"), tell(Api.LEAVE_GROUP, 5, leave));
        assertEquals(waiting.join().string("MemberId"), waiting.join().string("Leader"));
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

        Struct describe = new Struct().set("Groups", List.of("g")).set("IncludeAuthorizedOperations", false);
        assertEquals(told("그룹 조회", "Empty · 멤버 0명"), tell(Api.DESCRIBE_GROUPS, 5, describe));
        assertEquals(new Narration("전체 그룹 조회", "그룹 1개", List.of(), false, false),
                tell(Api.LIST_GROUPS, 5, new Struct().set("StatesFilter", List.of()).set("TypesFilter", List.of())));
        Struct delete = new Struct().set("GroupsNames", List.of("g"));
        assertEquals(told("그룹 삭제", "완료"), tell(Api.DELETE_GROUPS, 2, delete));
        assertEquals(refused("그룹 삭제", "없는 그룹"), tell(Api.DELETE_GROUPS, 2, delete));
        // v6 전에는 없는 그룹도 오류 없이 답함
        assertEquals(refused("그룹 조회", "없는 그룹"), tell(Api.DESCRIBE_GROUPS, 5, describe));
        assertEquals(refused("그룹 조회", "없는 그룹"), tell(Api.DESCRIBE_GROUPS, 6, describe));
    }

    @Test
    void 지원_기능_확인과_처리_못_한_요청() {
        assertEquals(new Narration("지원 기능 확인", "18가지 지원", List.of(), false, false),
                tell(Api.API_VERSIONS, 0, new Struct()));
        assertEquals(new Narration("지원 기능 확인", "모르는 버전 · 낮은 버전 안내", List.of(), false, true),
                tell(Api.API_VERSIONS, 99, null));
        assertEquals(new Narration("DeleteTopics 요청", "처리 불가 · 접속 종료", List.of(), false, true),
                Narration.rejected(20));
        assertEquals("알 수 없는 요청", Narration.rejected(-1).question());
    }
}
