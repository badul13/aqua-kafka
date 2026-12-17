package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.OffsetSpec;
import aquakafka.protocol.Struct;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** 오프셋 조회 - 처음·끝·시각으로 (ReplicaManager.fetchOffset) */
final class ListOffsetsHandler {

    private final Topics topics;

    ListOffsetsHandler(Topics topics) {
        this.topics = topics;
    }

    Struct handle(int version, Struct body) {
        List<Struct> results = new ArrayList<>();
        for (Struct request : body.structs("Topics")) {
            Topic topic = topics.get(request.string("Name"));
            Map<Integer, Struct> partitions = new LinkedHashMap<>();
            Set<Integer> seen = new HashSet<>();
            for (Struct partition : request.structs("Partitions")) {
                int index = partition.int32("PartitionIndex");
                Struct result = seen.add(index) ? find(version, topic, partition)
                        : new Struct().error(ErrorCode.INVALID_REQUEST);
                partitions.put(index, result.set("PartitionIndex", index));
            }
            results.add(new Struct().set("Name", request.string("Name"))
                    .set("Partitions", List.copyOf(partitions.values())));
        }
        return new Struct().set("Topics", results);
    }

    private static Struct find(int version, Topic topic, Struct request) {
        long timestamp = request.int64("Timestamp");
        OffsetSpec spec = OffsetSpec.of(timestamp);
        if (spec == null ? timestamp < 0 : version < spec.minVersion()) {
            return new Struct().error(ErrorCode.UNSUPPORTED_VERSION);
        }
        Topic.Partition partition = topic == null ? null : topic.partition(request.int32("PartitionIndex"));
        if (partition == null) {
            return new Struct().error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        ErrorCode problem = partition.checkEpoch(request.int32("CurrentLeaderEpoch"));
        if (problem != null) {
            return new Struct().error(problem);
        }
        try {
            Struct result = new Struct().error(ErrorCode.NONE);
            PartitionLog.TimestampOffset found = find(partition, spec, timestamp);
            return found == null ? result : result.set("Timestamp", found.timestamp()).set("Offset", found.offset())
                    .set("LeaderEpoch", found.leaderEpoch());
        } catch (IOException e) {
            topic.logFailure(partition, "오프셋 조회", e);
            return new Struct().error(ErrorCode.KAFKA_STORAGE_ERROR);
        }
    }

    /**
     * @param spec 시각으로 찾으면 null
     * @return 맞는 메시지가 없으면 null
     */
    private static PartitionLog.TimestampOffset find(Topic.Partition partition, OffsetSpec spec, long timestamp)
            throws IOException {
        PartitionLog log = partition.log();
        return switch (spec) {
            case null -> log.firstSince(timestamp);
            case LATEST -> new PartitionLog.TimestampOffset(-1, log.endOffset(), partition.leaderEpoch());
            case EARLIEST, EARLIEST_LOCAL ->
                    new PartitionLog.TimestampOffset(-1, log.startOffset(), partition.leaderEpoch());
            case MAX_TIMESTAMP -> log.latest();
            case LATEST_TIERED, EARLIEST_PENDING_UPLOAD -> null; // 원격 저장소용 값
        };
    }
}
