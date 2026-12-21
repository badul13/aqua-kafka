package aquakafka.observe;

import aquakafka.broker.Broker;
import aquakafka.broker.Topics;
import aquakafka.protocol.Api;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.LogConfig;
import aquakafka.storage.MetadataLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NarrationTest {

    @TempDir
    private Path data;
    private Topics topics;
    private Broker broker;

    @BeforeEach
    void open() throws IOException {
        MetadataLog metadata = MetadataLog.open(data);
        topics = new Topics(1, 1, metadata, LogConfig.DEFAULT);
        broker = new Broker(new Broker.Config(1, "cluster", "localhost", 9092, false), topics, metadata);
    }

    @AfterEach
    void close() {
        topics.close();
    }

    private Narration tell(Api api, int version, Struct request) {
        RequestHeader header = new RequestHeader(api, version, 1, "");
        return Narration.of(header, request, broker.handle(header, request, positions -> { }).join(), topics::nameOf);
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

    @Test
    void 지원_기능_확인과_처리_못_한_요청() {
        assertEquals(new Narration("지원 기능 확인", "7가지 지원", List.of(), false, false),
                tell(Api.API_VERSIONS, 0, new Struct()));
        assertEquals(new Narration("지원 기능 확인", "모르는 버전 · 낮은 버전 안내", List.of(), false, true),
                tell(Api.API_VERSIONS, 99, null));
        assertEquals(new Narration("JoinGroup 요청", "처리 불가 · 접속 종료", List.of(), false, true), Narration.rejected(11));
        assertEquals("알 수 없는 요청", Narration.rejected(-1).question());
    }
}
