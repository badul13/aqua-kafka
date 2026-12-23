package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.FetchSource;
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

    /** 확정된 자리를 아직 모른다고 답할 수 있는 첫 버전 */
    private static final int NOT_AVAILABLE_VERSION = 5;

    private final Topics topics;

    ListOffsetsHandler(Topics topics) {
        this.topics = topics;
    }

    Struct handle(int version, Struct body) {
        boolean follower = FetchSource.of(body).follower();
        List<Struct> results = new ArrayList<>();
        for (Struct request : body.structs("Topics")) {
            Topic topic = topics.get(request.string("Name"));
            Map<Integer, Struct> partitions = new LinkedHashMap<>();
            Set<Integer> seen = new HashSet<>();
            for (Struct partition : request.structs("Partitions")) {
                int index = partition.int32("PartitionIndex");
                Struct result = seen.add(index) ? find(version, follower, topic, partition)
                        : new Struct().error(ErrorCode.INVALID_REQUEST);
                partitions.put(index, result.set("PartitionIndex", index));
            }
            results.add(new Struct().set("Name", request.string("Name"))
                    .set("Partitions", List.copyOf(partitions.values())));
        }
        return new Struct().set("Topics", results);
    }

    private static Struct find(int version, boolean follower, Topic topic, Struct request) {
        long timestamp = request.int64("Timestamp");
        OffsetSpec spec = OffsetSpec.of(timestamp);
        if (spec == null ? timestamp < 0 : version < spec.minVersion()) {
            return new Struct().error(ErrorCode.UNSUPPORTED_VERSION);
        }
        Topic.Partition partition = topic == null ? null : topic.partition(request.int32("PartitionIndex"));
        if (partition == null) {
            return new Struct().error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        ErrorCode problem = partition.refusal(request.int32("CurrentLeaderEpoch"));
        if (problem != null) {
            return new Struct().error(problem);
        }
        try {
            PartitionLog log = partition.log();
            // 새 리더가 확정된 자리를 아직 모르는지 - 끝을 읽기 전에 확인해야 옛 끝을 답하지 않음
            boolean settling = !follower && partition.replica().settling();
            long limit = follower ? log.endOffset() : log.highWatermark();
            PartitionLog.TimestampOffset found = find(log, spec, timestamp, limit, partition.leaderEpoch());
            boolean fromStart = spec == OffsetSpec.EARLIEST || spec == OffsetSpec.EARLIEST_LOCAL;
            boolean visible = fromStart || found != null && found.offset() < limit;
            if (!visible && settling) {
                return new Struct().error(version >= NOT_AVAILABLE_VERSION ? ErrorCode.OFFSET_NOT_AVAILABLE
                        : ErrorCode.LEADER_NOT_AVAILABLE);
            }
            // 끝은 메시지가 없는 자리여도 답
            return visible || spec == OffsetSpec.LATEST ? found(found) : new Struct().error(ErrorCode.NONE);
        } catch (IOException e) {
            topic.logFailure(partition, "오프셋 조회", e);
            return new Struct().error(ErrorCode.KAFKA_STORAGE_ERROR);
        }
    }

    private static Struct found(PartitionLog.TimestampOffset found) {
        return new Struct().error(ErrorCode.NONE).set("Timestamp", found.timestamp()).set("Offset", found.offset())
                .set("LeaderEpoch", found.leaderEpoch());
    }

    /**
     * @param spec  시각으로 찾으면 null
     * @param limit 물은 쪽에게 보이는 끝
     * @return 맞는 메시지가 없으면 null
     */
    private static PartitionLog.TimestampOffset find(PartitionLog log, OffsetSpec spec, long timestamp, long limit,
                                                     int leaderEpoch) throws IOException {
        return switch (spec) {
            case null -> log.firstSince(timestamp);
            case LATEST -> new PartitionLog.TimestampOffset(-1, limit, leaderEpoch);
            case EARLIEST, EARLIEST_LOCAL -> new PartitionLog.TimestampOffset(-1, log.startOffset(), leaderEpoch);
            case MAX_TIMESTAMP -> log.latest();
            case LATEST_TIERED, EARLIEST_PENDING_UPLOAD -> null; // 원격 저장소용 값
        };
    }
}
