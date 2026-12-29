package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;

/** CreatePartitions 요청 하나의 검사와 배치 - 토픽마다 따로 성공하거나 거절 (ReplicationControlManager.createPartitions) */
final class PartitionAddition {

    private final ClusterImage image;

    PartitionAddition(ClusterImage image) {
        this.image = image;
    }

    Plan plan(Struct request) {
        List<Struct> requested = request.structs(TOPICS);
        Set<String> duplicates = Plan.repeated(requested.stream().map(topic -> topic.string(NAME)).toList());
        List<KeyValue> records = new ArrayList<>();
        List<Struct> results = new ArrayList<>();
        duplicates.forEach(name -> results.add(result(name, ErrorCode.INVALID_REQUEST, "Duplicate topic name.")));
        for (Struct asked : requested) {
            String name = asked.string(NAME);
            if (duplicates.contains(name)) {
                continue;
            }
            try {
                records.addAll(records(asked));
                results.add(result(name, ErrorCode.NONE, null));
            } catch (Rejected e) {
                results.add(result(name, e.error(), e.getMessage()));
            }
        }
        return new Plan(new Struct().set(RESULTS, results), request.bool(VALIDATE_ONLY) ? List.of() : records);
    }

    /** 새 파티션을 만드는 기록 - 사본 수는 있던 파티션과 같게 */
    private List<KeyValue> records(Struct request) {
        ClusterImage.TopicInfo topic = image.topic(request.string(NAME))
                .orElseThrow(() -> new Rejected(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, null));
        int before = topic.partitions().size();
        int added = added(topic, request.int32(COUNT));
        int replicas = topic.partitions().getFirst().replicas().size();
        List<KeyValue> records = new ArrayList<>();
        for (List<Integer> brokers : place(request.structs(ASSIGNMENTS), added, replicas)) {
            Placement.check(image, brokers, OptionalInt.of(replicas));
            records.add(Placement.partition(image, before + records.size(), brokers).record(topic.id()));
        }
        return records;
    }

    /**
     * @param count 늘린 뒤의 전체 수
     * @return 늘어나는 수
     */
    private static int added(ClusterImage.TopicInfo topic, int count) {
        int before = topic.partitions().size();
        if (count == before) {
            throw new Rejected(ErrorCode.INVALID_PARTITIONS, "Topic already has " + before + " partition(s).");
        }
        if (count < before) {
            throw new Rejected(ErrorCode.INVALID_PARTITIONS, "The topic " + topic.name() + " currently has " + before
                    + " partition(s); " + count + " would not be an increase.");
        }
        return count - before;
    }

    /**
     * 새 파티션마다 사본을 둘 브로커
     *
     * @param assignments 클라이언트가 고른 것 - 맡겼으면 null
     */
    private List<List<Integer>> place(List<Struct> assignments, int added, int replicas) {
        if (assignments == null) {
            return Placement.of(image.members(), added, replicas);
        }
        if (assignments.size() != added) {
            throw new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "Attempted to add " + added
                    + " additional partition(s), but only " + assignments.size() + " assignment(s) were specified.");
        }
        return assignments.stream().map(assignment -> assignment.int32s(BROKER_IDS)).toList();
    }

    private static Struct result(String name, ErrorCode error, String message) {
        return new Struct().set(NAME, name).error(error).set(ERROR_MESSAGE, message);
    }
}
