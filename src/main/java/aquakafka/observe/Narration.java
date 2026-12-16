package aquakafka.observe;

import aquakafka.protocol.ApiNames;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * 요청과 응답을 읽히는 말로 - 화면용
 *
 * @param topics  요청이 가리키는 토픽 이름 - 앞의 몇 개만
 * @param all     모든 토픽을 가리킴 - 이름은 생략
 * @param refused 원하는 답을 못 받음 - 화면에서 구분 표시
 */
public record Narration(String question, String answer, List<String> topics, boolean all, boolean refused) {

    static final int MAX_TOPICS = 20;

    private Narration(String question, String answer, boolean refused) {
        this(question, answer, List.of(), false, refused);
    }

    /** @param results 응답의 토픽 목록 */
    private static Narration about(List<Struct> results, String question, String answer, boolean refused) {
        // 번호로만 물은 모르는 토픽 - 이름 없음
        List<String> names = results.stream().map(result -> result.string("Name")).filter(Objects::nonNull)
                .limit(MAX_TOPICS).toList();
        return new Narration(question, answer, names, false, refused);
    }

    /** @param request 해석한 본문 - 모르는 버전의 ApiVersions 면 null */
    static Narration of(RequestHeader header, Struct request, Struct response, Function<UUID, String> topicNames) {
        return switch (header.api()) {
            case PRODUCE -> MessageNarration.produce(request, response, topicNames);
            case FETCH -> MessageNarration.fetch(request, response, topicNames);
            case LIST_OFFSETS -> MessageNarration.listOffsets(request, response);
            case INIT_PRODUCER_ID -> response.int16("ErrorCode") != 0
                    ? new Narration("프로듀서 번호 발급", "트랜잭션 미지원", true)
                    : new Narration("프로듀서 번호 발급", "번호 " + response.int64("ProducerId"), false);
            case API_VERSIONS -> apiVersions(response);
            case METADATA -> metadata(header.version(), request, response);
            case CREATE_TOPICS -> createTopics(request, response);
        };
    }

    /** 새 메시지도 오류도 없는 Fetch 응답 */
    static boolean nothingNew(Struct response) {
        return response.firstError() == 0 && response.structs("Responses").stream()
                .flatMap(topic -> topic.structs("Partitions").stream())
                .noneMatch(partition -> partition.records("Records").hasRemaining());
    }

    /** 응답 없이 접속을 닫은 요청 */
    static Narration rejected(int apiKey) {
        String name = ApiNames.of(apiKey);
        // 이름 없는 번호 - Kafka 가 아닌 프로그램의 접속일 가능성
        boolean known = !name.startsWith("ApiKey");
        return new Narration(known ? name + " 요청" : "알 수 없는 요청", "처리 불가 · 접속 종료", true);
    }

    private static Narration apiVersions(Struct response) {
        if (response.int16("ErrorCode") != 0) {
            return new Narration("지원 기능 확인", "모르는 버전 · 낮은 버전 안내", true);
        }
        return new Narration("지원 기능 확인", response.structs("ApiKeys").size() + "가지 지원", false);
    }

    private static Narration metadata(int version, Struct request, Struct response) {
        List<Struct> asked = request.structs("Topics");
        List<Struct> found = response.structs("Topics");
        if (asked == null || version == 0 && asked.isEmpty()) {
            return new Narration("전체 토픽 조회", "토픽 " + found.size() + "개", List.of(), true, false);
        }
        if (asked.isEmpty()) {
            return new Narration("브로커 위치 조회", "브로커 " + response.structs("Brokers").size() + "대", false);
        }
        if (found.size() != 1) {
            long missing = found.stream().filter(topic -> topic.int16("ErrorCode") != 0).count();
            return about(found, "토픽 " + found.size() + "개 조회",
                    missing == 0 ? "모두 있음" : missing + "개 조회 실패", missing > 0);
        }
        Struct topic = found.getFirst();
        int error = topic.int16("ErrorCode");
        return about(found, "토픽 조회", error == 0 ? "파티션 " + topic.structs("Partitions").size() + "개"
                : reason(error), error != 0);
    }

    private static Narration createTopics(Struct request, Struct response) {
        boolean check = request.bool("ValidateOnly");
        String question = check ? "생성 가능 여부 확인" : "토픽 생성";
        List<Struct> results = response.structs("Topics");
        if (results.size() != 1) {
            long failed = results.stream().filter(result -> result.int16("ErrorCode") != 0).count();
            List<String> parts = new ArrayList<>();
            if (failed < results.size()) {
                parts.add((results.size() - failed) + "개 " + (check ? "가능" : "완료"));
            }
            if (failed > 0) {
                parts.add(failed + "개 거절");
            }
            return about(results, "토픽 " + results.size() + "개 " + (check ? "생성 가능 여부 확인" : "생성"),
                    parts.isEmpty() ? "대상 없음" : String.join(" · ", parts), failed > 0);
        }
        Struct result = results.getFirst();
        int error = result.int16("ErrorCode");
        String answer = error != 0 ? reason(error)
                : (check ? "가능" : "완료") + " · 파티션 " + result.int32("NumPartitions") + "개";
        return about(results, question, answer, error != 0);
    }

    static String reason(int code) {
        ErrorCode error = ErrorCode.of(code);
        if (error == null) {
            return "오류 " + code;
        }
        return switch (error) {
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
            default -> "잘못된 요청";
        };
    }
}
