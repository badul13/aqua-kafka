package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterImage.Partition;
import aquakafka.cluster.MetadataRecords.Kind;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.FieldName;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * 있는 파티션의 리더와 isr 바꾸기 (ReplicationControlManager)
 * 리더는 확정된 메시지를 모두 가진 isr 안에서만 - 아무도 켜져 있지 않으면 하나가 돌아올 때까지 비워 둠
 */
final class PartitionChanges {

    /**
     * @param records 저장할 기록 - 바뀐 것이 없으면 빈 목록
     * @param elected 새 리더를 찾은 파티션 수
     */
    record Update(List<KeyValue> records, int elected) {

        private Update startingWith(KeyValue first) {
            return new Update(Stream.concat(Stream.of(first), records.stream()).toList(), elected);
        }

        private Update endingWith(KeyValue last) {
            return new Update(Stream.concat(records.stream(), Stream.of(last)).toList(), elected);
        }
    }

    /** @param records 저장할 기록 - 바뀐 것이 없으면 빈 목록 */
    record Plan(Struct response, List<KeyValue> records) {
    }

    /** 파티션 하나를 이렇게 바꿈 - 지금과 같으면 기록 없음 */
    private record Target(List<Integer> isr, int leader) {
    }

    private final ClusterImage image;

    PartitionChanges(ClusterImage image) {
        this.image = image;
    }

    // ── 브로커가 켜지고 꺼질 때 ──────────────────────────

    /** 응답이 끊겼거나 이제 꺼짐 (handleBrokerFenced) */
    Update fence(ClusterImage.Member member) {
        return without(member.id()).endingWith(registration(member, FENCED_CHANGE, MetadataRecords.ON));
    }

    /** 끄기 전에 맡은 것부터 넘김 (handleBrokerInControlledShutdown) */
    Update leave(ClusterImage.Member member) {
        return without(member.id())
                .startingWith(registration(member, IN_CONTROLLED_SHUTDOWN_CHANGE, MetadataRecords.ON));
    }

    /** 켜짐 - 맡을 브로커를 기다리던 파티션이 있으면 바로 (handleBrokerUnfenced) */
    Update unfence(ClusterImage.Member member) {
        return update(partition -> partition.leader() == ClusterImage.NO_LEADER,
                partition -> new Target(partition.isr(), elect(partition, partition.isr(),
                        broker -> broker == member.id() || active(broker))))
                .startingWith(registration(member, FENCED_CHANGE, MetadataRecords.OFF));
    }

    /** 모든 isr 에서 빼고, 맡던 파티션은 남은 사본에게 */
    Update without(int broker) {
        return update(partition -> partition.isr().contains(broker), partition -> {
            List<Integer> left = partition.isr().stream().filter(id -> id != broker).toList();
            // 마지막으로 남은 하나는 꺼져도 isr 에 - 확정된 메시지를 모두 가진 브로커가 누구인지 잊지 않게
            return new Target(left.isEmpty() ? partition.isr() : left, elect(partition, left, this::active));
        });
    }

    /** 배치할 때 정한 첫 번째 사본에게 되돌림 - 껐다 켠 브로커가 계속 놀지 않게 (maybeBalancePartitionLeaders) */
    Update balance() {
        return update(partition -> {
            int first = partition.replicas().getFirst();
            return partition.leader() != first && partition.isr().contains(first) && active(first);
        }, partition -> new Target(partition.isr(), partition.replicas().getFirst()));
    }

    private boolean active(int broker) {
        return image.member(broker).filter(ClusterImage.Member::active).isPresent();
    }

    private static KeyValue registration(ClusterImage.Member member, FieldName<Byte> field, byte change) {
        return Kind.BROKER_REGISTRATION_CHANGE.record(new Struct().set(BROKER_ID, member.id())
                .set(BROKER_EPOCH, member.epoch()).set(field, change));
    }

    /** isr 에서 맡을 수 있는 첫 번째 - 지금 리더가 먼저, 다음은 배치한 순서 (PartitionChangeBuilder.electLeader) */
    private static int elect(Partition partition, List<Integer> isr, IntPredicate candidate) {
        return IntStream.concat(IntStream.of(partition.leader()), partition.replicas().stream().mapToInt(id -> id))
                .filter(broker -> isr.contains(broker) && candidate.test(broker)).findFirst()
                .orElse(ClusterImage.NO_LEADER);
    }

    /** 해당하는 파티션마다 (generateLeaderAndIsrUpdates) */
    private Update update(Predicate<Partition> affected, Function<Partition, Target> decision) {
        List<KeyValue> records = new ArrayList<>();
        int elected = 0;
        for (ClusterImage.TopicInfo topic : image.topics()) {
            for (Partition partition : topic.partitions().stream().filter(affected).toList()) {
                Target target = decision.apply(partition);
                change(topic.id(), partition, target).map(Kind.PARTITION_CHANGE::record).ifPresent(records::add);
                if (target.leader != partition.leader() && target.leader != ClusterImage.NO_LEADER) {
                    elected++;
                }
            }
        }
        return new Update(records, elected);
    }

    /** 바뀌는 것만 */
    private static Optional<Struct> change(UUID topic, Partition partition, Target target) {
        boolean sameIsr = target.isr.equals(partition.isr());
        boolean sameLeader = target.leader == partition.leader();
        if (sameIsr && sameLeader) {
            return Optional.empty();
        }
        return Optional.of(new Struct().set(PARTITION_ID, partition.index()).set(TOPIC_ID, topic)
                .set(ISR, sameIsr ? null : target.isr)
                .set(LEADER, sameLeader ? MetadataRecords.SAME_LEADER : target.leader));
    }

    // ── 리더가 부탁할 때 ─────────────────────────────────

    /** 리더가 보낸 새 isr - 파티션마다 따로 성공하거나 거절 (alterPartition) */
    Plan alterIsr(Struct request) {
        int broker = request.int32(BROKER_ID);
        List<KeyValue> records = new ArrayList<>();
        List<Struct> topics = new ArrayList<>();
        for (Struct asked : request.structs(TOPICS)) {
            UUID topic = asked.uuid(TOPIC_ID);
            List<Struct> results = new ArrayList<>();
            for (Struct wanted : asked.structs(PARTITIONS)) {
                results.add(alter(broker, topic, wanted, records)
                        .set(PARTITION_INDEX, wanted.int32(PARTITION_INDEX)));
            }
            topics.add(new Struct().set(TOPIC_ID, topic).set(PARTITIONS, results));
        }
        return new Plan(new Struct().error(ErrorCode.NONE).set(TOPICS, topics), records);
    }

    /** @param records 받아들인 변경을 담을 곳 */
    private Struct alter(int broker, UUID id, Struct wanted, List<KeyValue> records) {
        Optional<ClusterImage.TopicInfo> topic = image.topic(id);
        if (topic.isEmpty()) {
            return new Struct().error(ErrorCode.UNKNOWN_TOPIC_ID);
        }
        Optional<Partition> found = topic.get().partition(wanted.int32(PARTITION_INDEX));
        if (found.isEmpty()) {
            return new Struct().error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        Partition partition = found.get();
        ErrorCode refusal = refusal(broker, partition, wanted);
        if (refusal != ErrorCode.NONE) {
            return new Struct().error(refusal);
        }
        Optional<Struct> change = change(id, partition, new Target(isr(wanted), partition.leader()));
        change.map(Kind.PARTITION_CHANGE::record).ifPresent(records::add);
        Partition result = change.map(partition::changed).orElse(partition);
        return new Struct().error(ErrorCode.NONE).set(LEADER_ID, result.leader())
                .set(LEADER_EPOCH, result.leaderEpoch()).set(ISR, result.isr())
                .set(LEADER_RECOVERY_STATE, (byte) 0).set(PARTITION_EPOCH, result.epoch());
    }

    private static List<Integer> isr(Struct wanted) {
        return wanted.structs(NEW_ISR_WITH_EPOCHS).stream().map(one -> one.int32(BROKER_ID)).toList();
    }

    /** 검사 순서까지 Kafka 와 같음 (validateAlterPartitionData) */
    private ErrorCode refusal(int broker, Partition partition, Struct wanted) {
        int leaderEpoch = wanted.int32(LEADER_EPOCH);
        int epoch = wanted.int32(PARTITION_EPOCH);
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
        for (Struct one : wanted.structs(NEW_ISR_WITH_EPOCHS)) {
            long known = one.int64(BROKER_EPOCH);
            if (image.member(one.int32(BROKER_ID)).filter(ClusterImage.Member::active)
                    .filter(member -> known == -1 || known == member.epoch()).isEmpty()) {
                return ErrorCode.INELIGIBLE_REPLICA;
            }
        }
        return ErrorCode.NONE;
    }
}
