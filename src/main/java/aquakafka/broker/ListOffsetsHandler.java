package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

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
import java.util.Optional;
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
        for (Struct request : body.structs(TOPICS)) {
            Optional<Topic> topic = topics.get(request.string(NAME));
            Map<Integer, Struct> partitions = new LinkedHashMap<>();
            Set<Integer> seen = new HashSet<>();
            for (Struct partition : request.structs(PARTITIONS)) {
                int index = partition.int32(PARTITION_INDEX);
                Struct result = !seen.add(index) ? new Struct().error(ErrorCode.INVALID_REQUEST)
                        : find(version, follower, topic.flatMap(found -> found.partition(index)), partition);
                partitions.put(index, result.set(PARTITION_INDEX, index));
            }
            results.add(new Struct().set(NAME, request.string(NAME))
                    .set(PARTITIONS, List.copyOf(partitions.values())));
        }
        return new Struct().set(TOPICS, results);
    }

    private static Struct find(int version, boolean follower, Optional<Topic.Partition> partition,
                               Struct request) {
        if (version < OffsetSpec.of(request.int64(TIMESTAMP)).minVersion()) {
            return new Struct().error(ErrorCode.UNSUPPORTED_VERSION);
        }
        return partition.map(found -> find(version, follower, found, request))
                .orElseGet(() -> new Struct().error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
    }

    private static Struct find(int version, boolean follower, Topic.Partition partition, Struct request) {
        ErrorCode problem = partition.refusal(request.int32(CURRENT_LEADER_EPOCH));
        if (problem != ErrorCode.NONE) {
            return new Struct().error(problem);
        }
        try {
            PartitionLog log = partition.log();
            // 새 리더가 확정된 자리를 아직 모르는지 - 끝을 읽기 전에 확인해야 옛 끝을 답하지 않음
            boolean settling = !follower && partition.replica().settling();
            long limit = follower ? log.endOffset() : log.highWatermark();
            long timestamp = request.int64(TIMESTAMP);
            OffsetSpec spec = OffsetSpec.of(timestamp);
            Optional<PartitionLog.TimestampOffset> found = find(log, spec, timestamp, limit, partition.leaderEpoch());
            boolean fromStart = spec == OffsetSpec.EARLIEST || spec == OffsetSpec.EARLIEST_LOCAL;
            boolean visible = fromStart || found.filter(one -> one.offset() < limit).isPresent();
            if (!visible && settling) {
                return new Struct().error(version >= NOT_AVAILABLE_VERSION ? ErrorCode.OFFSET_NOT_AVAILABLE
                        : ErrorCode.LEADER_NOT_AVAILABLE);
            }
            // 끝은 메시지가 없는 자리여도 답
            return visible || spec == OffsetSpec.LATEST ? found(found.orElseThrow())
                    : new Struct().error(ErrorCode.NONE);
        } catch (IOException e) {
            partition.logFailure("오프셋 조회", e);
            return new Struct().error(ErrorCode.KAFKA_STORAGE_ERROR);
        }
    }

    private static Struct found(PartitionLog.TimestampOffset found) {
        return new Struct().error(ErrorCode.NONE).set(TIMESTAMP, found.timestamp()).set(OFFSET, found.offset())
                .set(LEADER_EPOCH, found.leaderEpoch());
    }

    /** @param limit 물은 쪽에게 보이는 끝 */
    private static Optional<PartitionLog.TimestampOffset> find(PartitionLog log, OffsetSpec spec, long timestamp,
                                                               long limit, int leaderEpoch) throws IOException {
        return switch (spec) {
            case AT_TIMESTAMP -> log.firstSince(timestamp);
            case LATEST -> Optional.of(new PartitionLog.TimestampOffset(-1, limit, leaderEpoch));
            case EARLIEST, EARLIEST_LOCAL -> Optional.of(new PartitionLog.TimestampOffset(-1, log.startOffset(),
                    log.epochAt(log.startOffset())));
            case MAX_TIMESTAMP -> log.latest();
            // 원격 저장소용 값
            case LATEST_TIERED, EARLIEST_PENDING_UPLOAD, UNKNOWN -> Optional.empty();
        };
    }
}
