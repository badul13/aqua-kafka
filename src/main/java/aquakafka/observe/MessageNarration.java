package aquakafka.observe;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.FieldName;
import aquakafka.protocol.OffsetSpec;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.RecordBatch;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/** 메시지가 오가는 요청의 설명 - 파티션이 하나면 오프셋까지, 여럿이면 합계만 */
final class MessageNarration {

    /**
     * 파티션 하나에서 오간 것
     *
     * @param first 첫 메시지의 오프셋
     * @param count 메시지 수
     */
    private record Part(int partition, int error, long first, long count) {
    }

    private MessageNarration() {
    }

    static Narration produce(Struct request, Struct response, Function<UUID, Optional<String>> topicNames) {
        Set<String> names = new LinkedHashSet<>();
        List<Part> parts = new ArrayList<>();
        List<Struct> asked = request.structs(TOPIC_DATA);
        List<Struct> results = response.structs(RESPONSES);
        for (int i = 0; i < results.size(); i++) {
            addName(names, results.get(i), NAME, topicNames);
            List<Struct> sent = asked.get(i).structs(PARTITION_DATA);
            List<Struct> stored = results.get(i).structs(PARTITION_RESPONSES);
            for (int j = 0; j < stored.size(); j++) {
                int error = stored.get(j).int16(ERROR_CODE);
                long count = error != 0 ? 0 : RecordBatch.next(sent.get(j).bytes(RECORDS).duplicate())
                        .orElseThrow().count();
                parts.add(new Part(stored.get(j).int32(INDEX), error, stored.get(j).int64(BASE_OFFSET), count));
            }
        }
        return tell("메시지 쓰기", "개 저장", names, parts);
    }

    static Narration fetch(Struct request, Struct response, Function<UUID, Optional<String>> topicNames) {
        int error = response.int16(ERROR_CODE);
        if (error != 0) {
            return new Narration("메시지 읽기", Narration.reason(error), List.of(), false, true);
        }
        Set<String> names = new LinkedHashSet<>();
        List<Part> parts = new ArrayList<>();
        for (Struct topic : response.structs(RESPONSES)) {
            addName(names, topic, TOPIC, topicNames);
            for (Struct partition : topic.structs(PARTITIONS)) {
                int index = partition.int32(PARTITION_INDEX);
                ByteBuffer records = partition.bytes(RECORDS);
                long from = records.hasRemaining() ? fetchOffset(request, topic, index) : 0;
                parts.add(new Part(index, partition.int16(ERROR_CODE), from, nextOffset(records, from) - from));
            }
        }
        return tell("메시지 읽기", "개", names, parts);
    }

    private static long fetchOffset(Struct request, Struct topic, int partition) {
        return request.structs(TOPICS).stream()
                .filter(asked -> asked.string(TOPIC).equals(topic.string(TOPIC))
                        && asked.uuid(TOPIC_ID).equals(topic.uuid(TOPIC_ID)))
                .flatMap(asked -> asked.structs(PARTITIONS).stream())
                .filter(asked -> asked.int32(PARTITION) == partition)
                .mapToLong(asked -> asked.int64(FETCH_OFFSET)).findFirst().orElse(0);
    }

    /** 온전한 배치들의 다음 오프셋 - 하나도 없으면 from */
    private static long nextOffset(ByteBuffer records, long from) {
        long next = from;
        for (RecordBatch batch : RecordBatch.all(records.duplicate())) {
            next = batch.lastOffset() + 1;
        }
        return next;
    }

    private static void addName(Set<String> names, Struct topic, FieldName<String> field,
                                Function<UUID, Optional<String>> topicNames) {
        UUID id = topic.uuid(TOPIC_ID);
        (id.equals(Uuids.ZERO) ? Optional.of(topic.string(field)) : topicNames.apply(id)).ifPresent(names::add);
    }

    private static Narration tell(String question, String unit, Set<String> names, List<Part> parts) {
        List<Part> failed = parts.stream().filter(part -> part.error != 0).toList();
        List<Part> moved = parts.stream().filter(part -> part.count > 0).toList();
        String answer;
        if (parts.size() == 1 && failed.size() == 1) {
            answer = Narration.reason(failed.getFirst().error) + " · 파티션 " + failed.getFirst().partition;
        } else if (!failed.isEmpty()) {
            answer = "파티션 " + parts.size() + "곳 중 " + failed.size() + "곳 실패";
        } else if (moved.isEmpty()) {
            answer = "새 메시지 없음";
        } else if (moved.size() == 1) {
            Part part = moved.getFirst();
            answer = part.count + unit + " · 파티션 " + part.partition + " · 오프셋 " + part.first
                    + (part.count == 1 ? "" : "~" + (part.first + part.count - 1));
        } else {
            answer = moved.stream().mapToLong(Part::count).sum() + unit + " · 파티션 " + moved.size() + "곳";
        }
        return new Narration(question, answer, names.stream().limit(Narration.MAX_TOPICS).toList(), false,
                !failed.isEmpty());
    }

    static Narration listOffsets(Struct request, Struct response) {
        return lookUp("오프셋 조회", NAME, response,
                found -> describe(partitions(request).getFirst().int64(TIMESTAMP), found));
    }

    static Narration leaderEpochs(Struct response) {
        return lookUp("리더 교체 지점 조회", TOPIC, response, found -> "파티션 " + found.int32(PARTITION) + " · "
                + (found.int64(END_OFFSET) < 0 ? "기록 없음" : "오프셋 " + found.int64(END_OFFSET) + " 앞까지 같음"));
    }

    /**
     * @param name     토픽 이름이 적힌 필드
     * @param describe 파티션이 하나일 때의 답
     */
    private static Narration lookUp(String question, FieldName<String> name, Struct response,
                                    Function<Struct, String> describe) {
        List<String> names = response.structs(TOPICS).stream().map(topic -> topic.string(name))
                .limit(Narration.MAX_TOPICS).toList();
        List<Struct> found = partitions(response);
        long failed = found.stream().filter(partition -> partition.int16(ERROR_CODE) != 0).count();
        String answer;
        if (found.size() != 1) {
            answer = "파티션 " + found.size() + "곳" + (failed == 0 ? "" : " 중 " + failed + "곳 실패");
        } else if (failed > 0) {
            answer = Narration.reason(found.getFirst().int16(ERROR_CODE));
        } else {
            answer = describe.apply(found.getFirst());
        }
        return new Narration(question, answer, names, false, failed > 0);
    }

    private static List<Struct> partitions(Struct message) {
        return message.structs(TOPICS).stream().flatMap(topic -> topic.structs(PARTITIONS).stream()).toList();
    }

    /** @param found 맞는 메시지가 없으면 Offset 없음 */
    private static String describe(long timestamp, Struct found) {
        String where = "파티션 " + found.int32(PARTITION_INDEX) + " · ";
        if (!found.has(OFFSET)) {
            return where + "맞는 메시지 없음";
        }
        String kind = switch (OffsetSpec.of(timestamp)) {
            case EARLIEST -> "처음 ";
            case LATEST -> "끝 ";
            default -> "시각 기준 ";
        };
        return where + kind + found.int64(OFFSET);
    }
}
