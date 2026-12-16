package aquakafka.observe;

import aquakafka.protocol.OffsetSpec;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.RecordBatch;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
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

    static Narration produce(Struct request, Struct response, Function<UUID, String> topicNames) {
        Set<String> names = new LinkedHashSet<>();
        List<Part> parts = new ArrayList<>();
        List<Struct> asked = request.structs("TopicData");
        List<Struct> results = response.structs("Responses");
        for (int i = 0; i < results.size(); i++) {
            addName(names, results.get(i), "Name", topicNames);
            List<Struct> sent = asked.get(i).structs("PartitionData");
            List<Struct> stored = results.get(i).structs("PartitionResponses");
            for (int j = 0; j < stored.size(); j++) {
                int error = stored.get(j).int16("ErrorCode");
                long count = error != 0 ? 0 : RecordBatch.next(sent.get(j).records("Records").duplicate()).count();
                parts.add(new Part(stored.get(j).int32("Index"), error, stored.get(j).int64("BaseOffset"), count));
            }
        }
        return tell("메시지 쓰기", "개 저장", names, parts);
    }

    static Narration fetch(Struct request, Struct response, Function<UUID, String> topicNames) {
        int error = response.int16("ErrorCode");
        if (error != 0) {
            return new Narration("메시지 읽기", Narration.reason(error), List.of(), false, true);
        }
        Set<String> names = new LinkedHashSet<>();
        List<Part> parts = new ArrayList<>();
        for (Struct topic : response.structs("Responses")) {
            addName(names, topic, "Topic", topicNames);
            for (Struct partition : topic.structs("Partitions")) {
                int index = partition.int32("PartitionIndex");
                ByteBuffer records = partition.records("Records");
                long from = records.hasRemaining() ? fetchOffset(request, topic, index) : 0;
                parts.add(new Part(index, partition.int16("ErrorCode"), from, nextOffset(records, from) - from));
            }
        }
        return tell("메시지 읽기", "개", names, parts);
    }

    private static long fetchOffset(Struct request, Struct topic, int partition) {
        return request.structs("Topics").stream()
                .filter(asked -> asked.string("Topic").equals(topic.string("Topic"))
                        && asked.uuid("TopicId").equals(topic.uuid("TopicId")))
                .flatMap(asked -> asked.structs("Partitions").stream())
                .filter(asked -> asked.int32("Partition") == partition)
                .mapToLong(asked -> asked.int64("FetchOffset")).findFirst().orElse(0);
    }

    /** 온전한 배치들의 다음 오프셋 - 하나도 없으면 from */
    private static long nextOffset(ByteBuffer records, long from) {
        ByteBuffer in = records.duplicate();
        long next = from;
        for (RecordBatch batch = RecordBatch.next(in); batch != null; batch = RecordBatch.next(in)) {
            next = batch.lastOffset() + 1;
        }
        return next;
    }

    private static void addName(Set<String> names, Struct topic, String field, Function<UUID, String> topicNames) {
        UUID id = topic.uuid("TopicId");
        String name = id.equals(Uuids.ZERO) ? topic.string(field) : topicNames.apply(id);
        if (name != null) {
            names.add(name);
        }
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
        List<String> names = response.structs("Topics").stream().map(topic -> topic.string("Name"))
                .limit(Narration.MAX_TOPICS).toList();
        List<Struct> asked = partitions(request);
        List<Struct> found = partitions(response);
        long failed = found.stream().filter(partition -> partition.int16("ErrorCode") != 0).count();
        String answer;
        if (found.size() != 1) {
            answer = "파티션 " + found.size() + "곳" + (failed == 0 ? "" : " 중 " + failed + "곳 실패");
        } else if (failed > 0) {
            answer = Narration.reason(found.getFirst().int16("ErrorCode"));
        } else {
            answer = describe(asked.getFirst().int64("Timestamp"), found.getFirst());
        }
        return new Narration("오프셋 조회", answer, names, false, failed > 0);
    }

    private static List<Struct> partitions(Struct message) {
        return message.structs("Topics").stream().flatMap(topic -> topic.structs("Partitions").stream()).toList();
    }

    /** @param found 맞는 메시지가 없으면 Offset 없음 */
    private static String describe(long timestamp, Struct found) {
        String where = "파티션 " + found.int32("PartitionIndex") + " · ";
        if (!found.has("Offset")) {
            return where + "맞는 메시지 없음";
        }
        String kind = switch (OffsetSpec.of(timestamp)) {
            case EARLIEST -> "처음 ";
            case LATEST -> "끝 ";
            case null, default -> "시각 기준 ";
        };
        return where + kind + found.int64("Offset");
    }
}
