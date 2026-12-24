package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.PartitionLog;

import java.util.List;
import java.util.Optional;

/**
 * 리더 교체 횟수마다 메시지가 끝나는 자리 - 소비자가 읽던 자리가 리더 교체로 잘려 나갔는지 확인
 * (ReplicaManager.lastOffsetForLeaderEpoch)
 */
final class LeaderEpochHandler {

    private final Topics topics;

    LeaderEpochHandler(Topics topics) {
        this.topics = topics;
    }

    Struct handle(Struct body) {
        return new Struct().set(TOPICS, body.structs(TOPICS).stream().map(request -> {
            Optional<Topic> topic = topics.get(request.string(TOPIC));
            List<Struct> results = request.structs(PARTITIONS).stream()
                    .map(asked -> topic.flatMap(found -> found.partition(asked.int32(PARTITION)))
                            .map(partition -> find(partition, asked))
                            .orElseGet(() -> new Struct().error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION))
                            .set(PARTITION, asked.int32(PARTITION))).toList();
            return new Struct().set(TOPIC, request.string(TOPIC)).set(PARTITIONS, results);
        }).toList());
    }

    private static Struct find(Topic.Partition partition, Struct asked) {
        ErrorCode problem = partition.refusal(asked.int32(CURRENT_LEADER_EPOCH));
        if (problem != ErrorCode.NONE) {
            return new Struct().error(problem);
        }
        // 모르는 횟수면 둘 다 -1
        PartitionLog.EpochEnd end = partition.log().endOf(asked.int32(LEADER_EPOCH));
        return new Struct().error(ErrorCode.NONE).set(LEADER_EPOCH, end.epoch()).set(END_OFFSET, end.offset());
    }
}
