package aquakafka.cluster;

import aquakafka.cluster.MetadataRecords.Kind;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/** 있는 파티션의 리더와 isr 바꾸기 (ReplicationControlManager) */
final class PartitionChanges {

    /** @param records 저장할 기록 - 바뀐 것이 없으면 빈 목록 */
    record Plan(Struct response, List<KeyValue> records) {
    }

    private final ClusterImage image;

    PartitionChanges(ClusterImage image) {
        this.image = image;
    }

    /** 리더가 보낸 새 isr - 파티션마다 따로 성공하거나 거절 (alterPartition) */
    Plan alterIsr(Struct request) {
        int broker = request.int32("BrokerId");
        List<KeyValue> records = new ArrayList<>();
        List<Struct> topics = new ArrayList<>();
        for (Struct asked : request.structs("Topics")) {
            UUID id = asked.uuid("TopicId");
            ClusterImage.TopicInfo topic = image.topic(id);
            List<Struct> results = new ArrayList<>();
            for (Struct wanted : asked.structs("Partitions")) {
                int index = wanted.int32("PartitionIndex");
                ErrorCode refusal = topic == null ? ErrorCode.UNKNOWN_TOPIC_ID
                        : index < 0 || index >= topic.partitions().size() ? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
                        : refusal(broker, topic.partitions().get(index), wanted);
                results.add((refusal != null ? new Struct().error(refusal)
                        : change(id, topic.partitions().get(index), isr(wanted), records))
                        .set("PartitionIndex", index));
            }
            topics.add(new Struct().set("TopicId", id).set("Partitions", results));
        }
        return new Plan(new Struct().error(ErrorCode.NONE).set("Topics", topics), records);
    }

    private static List<Integer> isr(Struct wanted) {
        return wanted.structs("NewIsrWithEpochs").stream().map(one -> one.int32("BrokerId")).toList();
    }

    private static Struct change(UUID topic, ClusterImage.Partition partition, List<Integer> isr,
                                 List<KeyValue> records) {
        ClusterImage.Partition result = partition;
        if (!isr.equals(partition.isr())) {
            Struct change = new Struct().set("PartitionId", partition.index()).set("TopicId", topic).set("Isr", isr)
                    .set("Leader", MetadataRecords.SAME_LEADER);
            records.add(Kind.PARTITION_CHANGE.record(change));
            result = partition.changed(change);
        }
        return new Struct().error(ErrorCode.NONE).set("LeaderId", result.leader())
                .set("LeaderEpoch", result.leaderEpoch()).set("Isr", result.isr())
                .set("LeaderRecoveryState", (byte) 0).set("PartitionEpoch", result.epoch());
    }

    /** 검사 순서까지 Kafka 와 같음 (validateAlterPartitionData) - 문제없으면 null */
    private ErrorCode refusal(int broker, ClusterImage.Partition partition, Struct wanted) {
        int leaderEpoch = wanted.int32("LeaderEpoch");
        int epoch = wanted.int32("PartitionEpoch");
        if (leaderEpoch > partition.leaderEpoch() || epoch > partition.epoch()) {
            // 리더가 더 새것을 앎 - 이쪽이 물러난 줄 모르는 옛 컨트롤러
            return ErrorCode.NOT_CONTROLLER;
        }
        if (leaderEpoch < partition.leaderEpoch()) {
            return ErrorCode.FENCED_LEADER_EPOCH;
        }
        if (broker != partition.leader()) {
            return ErrorCode.INVALID_REQUEST;
        }
        if (epoch < partition.epoch()) {
            return ErrorCode.INVALID_UPDATE_VERSION;
        }
        List<Integer> isr = isr(wanted);
        if (isr.isEmpty() || new HashSet<>(isr).size() != isr.size() || !partition.replicas().containsAll(isr)
                || !isr.contains(partition.leader())) {
            return ErrorCode.INVALID_REQUEST;
        }
        for (Struct one : wanted.structs("NewIsrWithEpochs")) {
            ClusterImage.Member member = image.member(one.int32("BrokerId"));
            long known = one.int64("BrokerEpoch");
            if (member == null || !member.active() || known != -1 && known != member.epoch()) {
                return ErrorCode.INELIGIBLE_REPLICA;
            }
        }
        return null;
    }
}
