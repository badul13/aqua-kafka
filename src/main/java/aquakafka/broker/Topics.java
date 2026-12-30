package aquakafka.broker;

import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.TopicConfig;
import aquakafka.cluster.TopicNames;
import aquakafka.protocol.Uuids;
import aquakafka.replica.Replica;
import aquakafka.replica.Replicas;
import aquakafka.storage.LogConfig;
import aquakafka.storage.LogManager;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Consumer;

/**
 * 컨트롤러가 정한 토픽들과 그중 이 브로커가 가진 메시지
 * 읽기는 아무 스레드나, 바꾸는 쪽은 메타데이터를 받는 스레드 하나
 */
public final class Topics {

    /** offsets.topic.segment.bytes 기본값 */
    private static final int OFFSETS_SEGMENT_BYTES = 100 * 1024 * 1024;
    /** 그룹마다 마지막 기록은 항상 보존 (GroupCoordinatorService.groupMetadataTopicConfigs) */
    private static final Map<String, String> OFFSETS_CONFIGS = Map.of(TopicConfig.CLEANUP_POLICY.key(), "compact",
            TopicConfig.COMPRESSION_TYPE.key(), "producer",
            TopicConfig.SEGMENT_BYTES.key(), String.valueOf(OFFSETS_SEGMENT_BYTES));

    private final int nodeId;
    private final LogConfig config;
    private final LogManager logs;
    private final Replicas replicas;
    private final Map<String, Topic> byName = new ConcurrentSkipListMap<>();
    private final Map<UUID, Topic> byId = new ConcurrentHashMap<>();
    private volatile ClusterImage cluster = ClusterImage.EMPTY;

    Topics(int nodeId, LogConfig config, LogManager logs, Replicas replicas) {
        this.nodeId = nodeId;
        this.config = config;
        this.logs = logs;
        this.replicas = replicas;
    }

    /**
     * 바뀐 토픽만 새로 - 새로 맡은 파티션은 저장된 메시지까지 불러옴
     *
     * @param changed 바뀐 토픽마다 - 요청에 보이기 전에
     * @param deleted 지워진 토픽들 - 요청에 안 보이게 된 뒤, 메시지를 지우기 전에
     */
    void update(ClusterImage next, Consumer<Topic> changed, Consumer<List<Topic>> deleted) {
        if (cluster == ClusterImage.EMPTY) {
            setAsideStrays(next);
        }
        replicas.update(next);
        // 새 토픽보다 먼저 - 지우고 같은 이름으로 다시 만들었을 수 있음
        List<Topic> gone = all().stream().filter(topic -> next.topic(topic.id()).isEmpty()).toList();
        if (!gone.isEmpty()) {
            delete(gone, deleted);
        }
        for (ClusterImage.TopicInfo topic : next.topics()) {
            if (cluster.topic(topic.id()).filter(known -> known == topic).isEmpty()) {
                Topic updated = open(topic);
                changed.accept(updated);
                byId.put(topic.id(), updated);
                byName.put(topic.name(), updated);
            }
        }
        cluster = next;
        replicas.follow();
    }

    private void setAsideStrays(ClusterImage first) {
        try {
            logs.setAsideStrays((id, index) -> first.topic(id).flatMap(topic -> topic.partition(index))
                    .filter(partition -> partition.replicas().contains(nodeId)).isPresent());
        } catch (IOException e) {
            System.err.println("[aqua-kafka] 지워진 토픽의 폴더 확인 실패: " + e);
        }
    }

    private void delete(List<Topic> gone, Consumer<List<Topic>> deleted) {
        for (Topic topic : gone) {
            byId.remove(topic.id());
            byName.remove(topic.name());
        }
        deleted.accept(gone);
        List<Replica> stored = gone.stream().flatMap(topic -> topic.partitions().stream())
                .flatMap(partition -> partition.stored().stream()).toList();
        replicas.delete(stored);
        logs.delete(stored.stream().map(Replica::log).toList());
    }

    /** 이미 가진 사본은 그대로 이어서 */
    private Topic open(ClusterImage.TopicInfo topic) {
        // 오래된 그룹 기록도 나중 기록이 없으면 지금 상태 - 크기나 시간으로 지우면 안 됨
        LogConfig own = topic.name().equals(TopicNames.CONSUMER_OFFSETS) ? config.keepingAll(OFFSETS_SEGMENT_BYTES)
                : config;
        List<Topic.Partition> partitions = new ArrayList<>(topic.partitions().size());
        for (ClusterImage.Partition assigned : topic.partitions()) {
            Optional<Replica> replica = get(topic.id()).flatMap(before -> before.partition(assigned.index()))
                    .flatMap(Topic.Partition::stored);
            replica.ifPresent(known -> known.assign(assigned));
            if (replica.isEmpty() && assigned.replicas().contains(nodeId)) {
                replica = open(topic, assigned, own);
            }
            partitions.add(new Topic.Partition(topic.name(), assigned, assigned.leader() == nodeId, replica));
        }
        return new Topic(topic.name(), topic.id(), topic.createdAt(), List.copyOf(partitions));
    }

    /** @return 못 열면 없음 - 그 파티션만 사용 불가 */
    private Optional<Replica> open(ClusterImage.TopicInfo topic, ClusterImage.Partition assigned,
                                   LogConfig config) {
        try {
            PartitionLog log = logs.open(topic.name(), topic.id(), assigned.index(), config);
            logs.add(log);
            return Optional.of(replicas.add(topic, assigned, log));
        } catch (IOException | RuntimeException e) {
            System.err.printf("[aqua-kafka] %s-%d 열기 실패 - 이 파티션은 사용 불가: %s%n", topic.name(),
                    assigned.index(), e);
            return Optional.empty();
        }
    }

    /** 이 토픽들이 있는 클러스터의 지금 모습 */
    public ClusterImage cluster() {
        return cluster;
    }

    /** 이름순 */
    public List<Topic> all() {
        return List.copyOf(byName.values());
    }

    public boolean contains(String name) {
        return byName.containsKey(name);
    }

    Optional<Topic> get(String name) {
        return Optional.ofNullable(byName.get(name));
    }

    Optional<Topic> get(UUID id) {
        return Optional.ofNullable(byId.get(id));
    }

    /** 요청이 가리키는 토픽 - 번호가 있으면 번호로, 없으면 이름으로 */
    Optional<Topic> find(UUID id, String name) {
        return id.equals(Uuids.ZERO) ? get(name) : get(id);
    }

    /** 토픽에 정해진 설정 - 이름 → 값 */
    Map<String, String> configs(Topic topic) {
        return topic.name().equals(TopicNames.CONSUMER_OFFSETS) ? OFFSETS_CONFIGS : Map.of();
    }

    public Optional<String> nameOf(UUID id) {
        return get(id).map(Topic::name);
    }
}
