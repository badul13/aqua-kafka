package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.MetadataRecords.Decoded;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** 어느 순간의 클러스터 - 브로커와 토픽 전부, 바뀌면 새로 만듦 (MetadataImage) */
public final class ClusterImage {

    public static final int NO_LEADER = -1;
    public static final ClusterImage EMPTY = new ClusterImage(new TreeMap<>(), new TreeMap<>(), new HashMap<>(), 0);

    /**
     * @param epoch   등록할 때마다 바뀌는 번호 - 껐다 켠 브로커의 옛 요청을 구분
     * @param fenced  연락이 끊겼거나 아직 준비 중 - 클라이언트에게 알리지 않음
     * @param leaving 끄는 중 - 리더로 뽑지 않음
     */
    public record Member(int id, long epoch, UUID incarnation, String host, int port, boolean fenced,
                         boolean leaving) {

        public boolean alive() {
            return !fenced;
        }

        /** 리더를 맡을 수 있음 */
        public boolean active() {
            return !fenced && !leaving;
        }
    }

    /**
     * @param replicas 사본을 가진 브로커 - 첫 번째가 선호 리더
     * @param isr      리더를 따라잡은 사본
     * @param leader   맡을 브로커가 없으면 -1
     * @param epoch    리더나 isr 이 바뀔 때마다 커지는 번호
     */
    public record Partition(int index, List<Integer> replicas, List<Integer> isr, int leader, int leaderEpoch,
                            int epoch) {

        /** 이 파티션을 만드는 기록 */
        KeyValue record(UUID topicId) {
            return MetadataRecords.Kind.PARTITION.record(new Struct().set(PARTITION_ID, index)
                    .set(TOPIC_ID, topicId).set(REPLICAS, replicas).set(ISR, isr).set(LEADER, leader)
                    .set(LEADER_EPOCH, leaderEpoch).set(PARTITION_EPOCH, epoch));
        }

        /** 리더를 적은 기록이면 같은 브로커여도 leaderEpoch 가 커짐 (PartitionRegistration.merge) */
        Partition changed(Struct change) {
            List<Integer> newIsr = change.int32s(ISR) == null ? isr : List.copyOf(change.int32s(ISR));
            int leaderChange = change.int32(LEADER);
            boolean same = leaderChange == MetadataRecords.SAME_LEADER;
            return new Partition(index, replicas, newIsr, same ? leader : leaderChange,
                    same ? leaderEpoch : leaderEpoch + 1, epoch + 1);
        }
    }

    public record TopicInfo(String name, UUID id, long createdAt, List<Partition> partitions) {

        public Optional<Partition> partition(int index) {
            return index >= 0 && index < partitions.size() ? Optional.of(partitions.get(index)) : Optional.empty();
        }

        /** 이 토픽을 만드는 기록 - 만든 시각은 기록한 시각이라 따로 없음 */
        List<KeyValue> records() {
            List<KeyValue> records = new ArrayList<>();
            records.add(MetadataRecords.Kind.TOPIC.record(new Struct().set(NAME, name).set(TOPIC_ID, id)));
            partitions.forEach(partition -> records.add(partition.record(id)));
            return records;
        }
    }

    private final Map<Integer, Member> members;
    private final Map<String, TopicInfo> topics;
    private final Map<UUID, String> names;
    private final long nextProducerId;

    private ClusterImage(Map<Integer, Member> members, Map<String, TopicInfo> topics, Map<UUID, String> names,
                         long nextProducerId) {
        this.members = members;
        this.topics = topics;
        this.names = names;
        this.nextProducerId = nextProducerId;
    }

    /** 번호순 */
    public Collection<Member> members() {
        return Collections.unmodifiableCollection(members.values());
    }

    /** 등록한 적이 있는 브로커 */
    public Optional<Member> member(int id) {
        return Optional.ofNullable(members.get(id));
    }

    public boolean alive(int id) {
        return member(id).filter(Member::alive).isPresent();
    }

    /** 리더를 맡을 수 있음 */
    boolean active(int id) {
        return member(id).filter(Member::active).isPresent();
    }

    /** 리더를 맡은 파티션이 있음 */
    boolean leads(int broker) {
        return topics.values().stream().flatMap(topic -> topic.partitions.stream())
                .anyMatch(partition -> partition.leader == broker);
    }

    /** 이름순 */
    public Collection<TopicInfo> topics() {
        return Collections.unmodifiableCollection(topics.values());
    }

    public Optional<TopicInfo> topic(String name) {
        return Optional.ofNullable(topics.get(name));
    }

    public Optional<TopicInfo> topic(UUID id) {
        return Optional.ofNullable(names.get(id)).flatMap(this::topic);
    }

    long nextProducerId() {
        return nextProducerId;
    }

    /** 배치 하나를 반영한 새 모습 */
    ClusterImage with(RecordBatch batch) throws IOException {
        return batch.control() ? this : with(batch.baseTimestamp(), batch.records());
    }

    /** @param timestamp 기록한 시각 - 새 토픽의 만든 시각 */
    ClusterImage with(long timestamp, List<KeyValue> records) throws IOException {
        Builder builder = new Builder(this, timestamp);
        for (KeyValue record : records) {
            builder.apply(MetadataRecords.decode(record));
        }
        return builder.build();
    }

    private static final class Builder {

        private final Map<Integer, Member> members;
        private final Map<String, TopicInfo> topics;
        private final Map<UUID, String> names;
        /** 이번에 바뀐 토픽의 파티션 - 토픽마다 한 번만 복사 */
        private final Map<String, List<Partition>> changed = new HashMap<>();
        private final long timestamp;
        private long nextProducerId;

        private Builder(ClusterImage before, long timestamp) {
            members = new TreeMap<>(before.members);
            topics = new TreeMap<>(before.topics);
            names = new HashMap<>(before.names);
            nextProducerId = before.nextProducerId;
            this.timestamp = timestamp;
        }

        private void apply(Decoded record) {
            Struct value = record.value();
            switch (record.kind()) {
                case REGISTER_BROKER -> {
                    Struct endpoint = value.structs(END_POINTS).getFirst();
                    int id = value.int32(BROKER_ID);
                    members.put(id, new Member(id, value.int64(BROKER_EPOCH), value.uuid(INCARNATION_ID),
                            endpoint.string(HOST), endpoint.int32(PORT), value.bool(FENCED),
                            value.bool(IN_CONTROLLED_SHUTDOWN)));
                }
                case BROKER_REGISTRATION_CHANGE -> members.computeIfPresent(value.int32(BROKER_ID),
                        (id, before) -> new Member(id, before.epoch, before.incarnation, before.host, before.port,
                                switched(before.fenced, value.int8(FENCED_CHANGE)),
                                switched(before.leaving, value.int8(IN_CONTROLLED_SHUTDOWN_CHANGE))));
                case TOPIC -> {
                    String name = value.string(NAME);
                    topics.put(name, new TopicInfo(name, value.uuid(TOPIC_ID), timestamp, List.of()));
                    names.put(value.uuid(TOPIC_ID), name);
                }
                case PARTITION -> partitions(value).add(new Partition(value.int32(PARTITION_ID),
                        List.copyOf(value.int32s(REPLICAS)), List.copyOf(value.int32s(ISR)),
                        value.int32(LEADER), value.int32(LEADER_EPOCH), value.int32(PARTITION_EPOCH)));
                case PARTITION_CHANGE -> partitions(value).replaceAll(partition ->
                        partition.index == value.int32(PARTITION_ID) ? partition.changed(value) : partition);
                case REMOVE_TOPIC -> {
                    String name = names.remove(value.uuid(TOPIC_ID));
                    topics.remove(name);
                    changed.remove(name);
                }
                case PRODUCER_IDS -> nextProducerId = value.int64(NEXT_PRODUCER_ID);
            }
        }

        private static boolean switched(boolean before, int change) {
            return change == 0 ? before : change == MetadataRecords.ON;
        }

        private List<Partition> partitions(Struct value) {
            String name = names.get(value.uuid(TOPIC_ID));
            return changed.computeIfAbsent(name, same -> new ArrayList<>(topics.get(name).partitions));
        }

        private ClusterImage build() {
            changed.forEach((name, partitions) -> topics.computeIfPresent(name, (same, topic) ->
                    new TopicInfo(name, topic.id, topic.createdAt, List.copyOf(partitions))));
            return new ClusterImage(members, topics, names, nextProducerId);
        }
    }
}
