package aquakafka.observe;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ConfigResource;
import aquakafka.protocol.ApiNames;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * 요청과 응답을 읽히는 말로 - 화면용
 *
 * @param group   요청이 가리키는 그룹 - 없으면 null
 * @param topics  요청이 가리키는 토픽 이름 - 앞의 몇 개만
 * @param all     모든 토픽을 가리킴 - 이름은 생략
 * @param refused 원하는 답을 못 받음 - 화면에서 구분 표시
 */
public record Narration(String question, String answer, String group, List<String> topics, boolean all,
                        boolean refused) {

    static final int MAX_TOPICS = 20;

    Narration(String question, String answer, List<String> topics, boolean all, boolean refused) {
        this(question, answer, null, topics, all, refused);
    }

    private Narration(String question, String answer, boolean refused) {
        this(question, answer, List.of(), false, refused);
    }

    /** @param results 응답의 토픽 목록 */
    private static Narration about(List<Struct> results, String question, String answer, boolean refused) {
        // 번호로만 물은 모르는 토픽 - 이름 없음
        List<String> names = results.stream().map(result -> result.string(NAME)).filter(Objects::nonNull)
                .limit(MAX_TOPICS).toList();
        return new Narration(question, answer, names, false, refused);
    }

    /**
     * @param request 해석한 본문 - 모르는 버전의 ApiVersions 면 빈 본문
     * @param repeated 지난번과 똑같은 요청
     */
    static Narration of(RequestHeader header, Struct request, Struct response, boolean repeated,
                        Function<UUID, Optional<String>> topicNames) {
        return switch (header.api()) {
            case PRODUCE -> MessageNarration.produce(request, response, topicNames);
            case FETCH -> MessageNarration.fetch(request, response, topicNames);
            case LIST_OFFSETS -> MessageNarration.listOffsets(request, response);
            case OFFSET_FOR_LEADER_EPOCH -> MessageNarration.leaderEpochs(response);
            case INIT_PRODUCER_ID -> response.int16(ERROR_CODE) != 0
                    ? new Narration("프로듀서 번호 발급", reason(response.int16(ERROR_CODE)), true)
                    : new Narration("프로듀서 번호 발급", "번호 " + response.int64(PRODUCER_ID), false);
            case API_VERSIONS -> apiVersions(response);
            case METADATA -> metadata(header.version(), request, response);
            case CREATE_TOPICS -> createTopics(request, response);
            case CREATE_PARTITIONS -> createPartitions(request, response);
            case DELETE_TOPICS -> deleteTopics(response);
            case DESCRIBE_CONFIGS -> describeConfigs(response);
            case FIND_COORDINATOR -> GroupNarration.findCoordinator(request, response);
            case JOIN_GROUP -> GroupNarration.join(request, response);
            case SYNC_GROUP -> GroupNarration.sync(request, response);
            case HEARTBEAT -> GroupNarration.heartbeat(request, response);
            case LEAVE_GROUP -> GroupNarration.leave(request, response);
            case OFFSET_COMMIT -> GroupNarration.commit(request, response, repeated);
            case OFFSET_FETCH -> GroupNarration.fetch(request, response);
            case OFFSET_DELETE -> GroupNarration.deleteOffsets(request, response);
            case DESCRIBE_GROUPS -> GroupNarration.describe(response);
            case LIST_GROUPS -> GroupNarration.list(response);
            case DELETE_GROUPS -> GroupNarration.delete(response);
            // 브로커끼리의 요청은 기록하지 않음
            case VOTE, BEGIN_QUORUM_EPOCH, END_QUORUM_EPOCH, ALTER_PARTITION, ENVELOPE, BROKER_REGISTRATION,
                 BROKER_HEARTBEAT, ALLOCATE_PRODUCER_IDS -> throw new IllegalArgumentException(header.api().toString());
        };
    }

    /** 새 메시지도 오류도 없는 Fetch 응답 */
    static boolean nothingNew(Struct response) {
        return response.firstError() == 0 && response.structs(RESPONSES).stream()
                .flatMap(topic -> topic.structs(PARTITIONS).stream())
                .noneMatch(partition -> partition.bytes(RECORDS).hasRemaining());
    }

    /** 응답 없이 접속을 닫은 요청 */
    static Narration rejected(int apiKey) {
        String name = ApiNames.of(apiKey);
        // 이름 없는 번호 - Kafka 가 아닌 프로그램의 접속일 가능성
        boolean known = !name.startsWith("ApiKey");
        return new Narration(known ? name + " 요청" : "알 수 없는 요청", "처리 불가 · 접속 종료", true);
    }

    private static Narration apiVersions(Struct response) {
        if (response.int16(ERROR_CODE) != 0) {
            return new Narration("지원 기능 확인", "모르는 버전 · 낮은 버전 안내", true);
        }
        return new Narration("지원 기능 확인", response.structs(API_KEYS).size() + "가지 지원", false);
    }

    private static Narration metadata(int version, Struct request, Struct response) {
        List<Struct> asked = request.structs(TOPICS);
        List<Struct> found = response.structs(TOPICS);
        if (asked == null || version == 0 && asked.isEmpty()) {
            return new Narration("전체 토픽 조회", "토픽 " + found.size() + "개", List.of(), true, false);
        }
        if (asked.isEmpty()) {
            return new Narration("브로커 위치 조회", "브로커 " + response.structs(BROKERS).size() + "대", false);
        }
        if (found.size() != 1) {
            long missing = found.stream().filter(topic -> topic.int16(ERROR_CODE) != 0).count();
            return about(found, "토픽 " + found.size() + "개 조회",
                    missing == 0 ? "모두 있음" : missing + "개 조회 실패", missing > 0);
        }
        Struct topic = found.getFirst();
        int error = topic.int16(ERROR_CODE);
        return about(found, "토픽 조회", error == 0 ? "파티션 " + topic.structs(PARTITIONS).size() + "개"
                : reason(error), error != 0);
    }

    private static Narration createTopics(Struct request, Struct response) {
        boolean check = request.bool(VALIDATE_ONLY);
        List<Struct> results = response.structs(TOPICS);
        if (results.size() != 1) {
            return many(results, "토픽 " + results.size() + "개 " + (check ? "생성 가능 여부 확인" : "생성"), check);
        }
        return one(results, check ? "생성 가능 여부 확인" : "토픽 생성",
                done(check) + " · 파티션 " + results.getFirst().int32(NUM_PARTITIONS) + "개");
    }

    private static Narration createPartitions(Struct request, Struct response) {
        boolean check = request.bool(VALIDATE_ONLY);
        String question = check ? "파티션 추가 가능 여부 확인" : "파티션 추가";
        List<Struct> results = response.structs(RESULTS);
        if (results.size() != 1) {
            return many(results, "토픽 " + results.size() + "개 " + question, check);
        }
        // 응답에는 개수가 없음 - 요청에 적은 늘린 뒤의 수
        return one(results, question, done(check) + " · 파티션 " + request.structs(TOPICS).getFirst().int32(COUNT) + "개");
    }

    private static Narration deleteTopics(Struct response) {
        List<Struct> results = response.structs(RESPONSES);
        return results.size() == 1 ? one(results, "토픽 삭제", done(false))
                : many(results, "토픽 " + results.size() + "개 삭제", false);
    }

    private static Narration describeConfigs(Struct response) {
        List<Struct> results = response.structs(RESULTS);
        List<String> names = results.stream()
                .filter(result -> ConfigResource.of(result).filter(ConfigResource.TOPIC::equals).isPresent())
                .map(result -> result.string(RESOURCE_NAME)).limit(MAX_TOPICS).toList();
        if (results.size() != 1) {
            long failed = results.stream().filter(result -> result.int16(ERROR_CODE) != 0).count();
            return new Narration("설정 " + results.size() + "곳 조회",
                    failed == 0 ? "모두 있음" : failed + "개 조회 실패", names, false, failed > 0);
        }
        int error = results.getFirst().int16(ERROR_CODE);
        return new Narration("설정 조회", error != 0 ? reason(error)
                : "설정 " + results.getFirst().structs(CONFIGS).size() + "개", names, false, error != 0);
    }

    private static String done(boolean check) {
        return check ? "가능" : "완료";
    }

    /** 토픽 하나를 바꾼 결과 */
    private static Narration one(List<Struct> results, String question, String done) {
        int error = results.getFirst().int16(ERROR_CODE);
        return about(results, question, error != 0 ? reason(error) : done, error != 0);
    }

    /** 토픽 여러 개를 바꾼 결과 */
    private static Narration many(List<Struct> results, String question, boolean check) {
        long failed = results.stream().filter(result -> result.int16(ERROR_CODE) != 0).count();
        List<String> parts = new ArrayList<>();
        if (failed < results.size()) {
            parts.add((results.size() - failed) + "개 " + done(check));
        }
        if (failed > 0) {
            parts.add(failed + "개 거절");
        }
        return about(results, question, parts.isEmpty() ? "대상 없음" : String.join(" · ", parts), failed > 0);
    }

    static String reason(int code) {
        return switch (ErrorCode.of(code)) {
            case UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_ID -> "없는 토픽";
            case INVALID_TOPIC_EXCEPTION -> "쓸 수 없는 이름";
            case TOPIC_ALREADY_EXISTS -> "이미 있는 토픽";
            case INVALID_PARTITIONS -> "잘못된 파티션 수";
            case INVALID_REPLICATION_FACTOR -> "만들 수 없는 사본 수";
            case INVALID_REPLICA_ASSIGNMENT -> "잘못된 배치";
            case INVALID_CONFIG -> "지원하지 않는 설정";
            case POLICY_VIOLATION -> "너무 많은 파티션";
            case OFFSET_OUT_OF_RANGE -> "범위 밖 오프셋";
            case CORRUPT_MESSAGE, INVALID_RECORD -> "깨진 메시지";
            case MESSAGE_TOO_LARGE -> "너무 큰 메시지";
            case INVALID_TIMESTAMP -> "잘못된 시각";
            case INVALID_REQUIRED_ACKS -> "잘못된 acks";
            case OUT_OF_ORDER_SEQUENCE_NUMBER -> "순번 빠짐";
            case INVALID_PRODUCER_EPOCH -> "밀려난 프로듀서";
            case TRANSACTIONAL_ID_AUTHORIZATION_FAILED -> "트랜잭션 미지원";
            case KAFKA_STORAGE_ERROR -> "디스크 오류";
            case FETCH_SESSION_ID_NOT_FOUND -> "모르는 세션";
            case LEADER_NOT_AVAILABLE -> "리더 없는 파티션";
            case NOT_LEADER_OR_FOLLOWER, FENCED_LEADER_EPOCH, UNKNOWN_LEADER_EPOCH -> "리더가 바뀐 파티션";
            case OFFSET_NOT_AVAILABLE -> "새 리더 준비 중";
            case NOT_ENOUGH_REPLICAS, NOT_ENOUGH_REPLICAS_AFTER_APPEND -> "모자란 사본";
            case REQUEST_TIMED_OUT -> "시간 초과";
            case COORDINATOR_NOT_AVAILABLE, COORDINATOR_LOAD_IN_PROGRESS -> "담당 브로커 준비 중";
            case NOT_COORDINATOR -> "담당 브로커 아님";
            case INVALID_GROUP_ID -> "쓸 수 없는 그룹 이름";
            case GROUP_ID_NOT_FOUND -> "없는 그룹";
            case NON_EMPTY_GROUP -> "멤버가 남은 그룹";
            case GROUP_MAX_SIZE_REACHED -> "최대 멤버 수 초과";
            case GROUP_SUBSCRIBED_TO_TOPIC -> "구독 중인 토픽";
            case INCONSISTENT_GROUP_PROTOCOL -> "다른 멤버와 맞지 않는 방식";
            case INVALID_SESSION_TIMEOUT -> "범위 밖 세션 시간";
            case UNKNOWN_MEMBER_ID -> "모르는 멤버";
            case MEMBER_ID_REQUIRED -> "멤버 번호 필요";
            case FENCED_INSTANCE_ID -> "같은 이름의 새 멤버로 교체";
            case ILLEGAL_GENERATION -> "지난 세대";
            case REBALANCE_IN_PROGRESS -> "파티션 다시 나누는 중";
            case OFFSET_METADATA_TOO_LARGE -> "너무 긴 메모";
            case UNKNOWN_SERVER_ERROR -> "브로커 내부 오류";
            default -> "잘못된 요청";
        };
    }
}
