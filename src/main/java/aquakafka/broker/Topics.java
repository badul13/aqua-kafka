package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Uuids;
import aquakafka.storage.MetadataLog;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * 토픽 목록 - 데이터 폴더에 저장, 재시작하면 이어서
 * 읽기는 아무 스레드나, 이름 확인부터 추가까지는 이 객체의 락 안에서
 */
public final class Topics implements AutoCloseable {

    private final int nodeId;
    private final int defaultPartitions;
    private final MetadataLog metadata;
    private final Map<String, Topic> byName = new ConcurrentSkipListMap<>();
    private final Map<UUID, Topic> byId = new ConcurrentHashMap<>();

    /** 저장된 토픽과 메시지까지 불러옴 */
    public Topics(int nodeId, int defaultPartitions, MetadataLog metadata) throws IOException {
        this.nodeId = nodeId;
        this.defaultPartitions = defaultPartitions;
        this.metadata = metadata;
        for (MetadataLog.TopicEntry entry : metadata.topics()) {
            put(open(entry));
        }
    }

    private Topic open(MetadataLog.TopicEntry entry) throws IOException {
        List<Topic.Partition> partitions = new ArrayList<>(entry.partitions());
        for (int i = 0; i < entry.partitions(); i++) {
            partitions.add(new Topic.Partition(i, nodeId, 0, List.of(nodeId), List.of(nodeId),
                    PartitionLog.open(metadata.directory(), entry.name(), i)));
        }
        return new Topic(entry.name(), entry.id(), entry.createdAt(), List.copyOf(partitions));
    }

    /** 이름순 */
    public List<Topic> all() {
        return List.copyOf(byName.values());
    }

    public boolean contains(String name) {
        return byName.containsKey(name);
    }

    Topic get(String name) {
        return byName.get(name);
    }

    Topic get(UUID id) {
        return byId.get(id);
    }

    /** 요청이 가리키는 토픽 - 번호가 있으면 번호로, 없으면 이름으로 */
    Topic find(UUID id, String name) {
        return id.equals(Uuids.ZERO) ? get(name) : get(id);
    }

    /** 모르는 번호면 null */
    public String nameOf(UUID id) {
        Topic topic = get(id);
        return topic == null ? null : topic.name();
    }

    int defaultPartitions() {
        return defaultPartitions;
    }

    /** @throws Topic.Rejected 이름 규칙 위반·중복 */
    void checkName(String name) {
        // 이미 있음이 가장 우선 - 이름 검사 결과를 덮어씀 (ReplicationControlManager.createTopics)
        if (byName.containsKey(name)) {
            throw new Topic.Rejected(ErrorCode.TOPIC_ALREADY_EXISTS, "Topic '" + name + "' already exists.");
        }
        String unified = TopicNames.unified(name);
        for (String other : byName.keySet()) {
            if (TopicNames.unified(other).equals(unified)) {
                throw new Topic.Rejected(ErrorCode.INVALID_TOPIC_EXCEPTION,
                        "Topic '" + name + "' collides with existing topic: " + other);
            }
            if (other.equalsIgnoreCase(name) && metadata.ignoresCase()) {
                // 폴더가 하나로 겹쳐 두 토픽의 메시지가 섞임
                throw new Topic.Rejected(ErrorCode.INVALID_TOPIC_EXCEPTION,
                        "Topic '" + name + "' shares its folder with existing topic: " + other);
            }
        }
        String problem = TopicNames.problem(name);
        if (problem != null) {
            throw new Topic.Rejected(ErrorCode.INVALID_TOPIC_EXCEPTION, problem);
        }
    }

    /**
     * 자동 배치 - 브로커가 한 대라 사본은 늘 자기 자신
     *
     * @param partitions -1 이면 기본 개수
     * @param replicas   -1 이면 기본 사본 수(1)
     */
    Topic plan(String name, int partitions, int replicas) {
        if (replicas < -1 || replicas == 0) {
            throw new Topic.Rejected(ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Replication factor must be larger than 0, or -1 to use the default value.");
        }
        if (partitions < -1 || partitions == 0) {
            throw new Topic.Rejected(ErrorCode.INVALID_PARTITIONS,
                    "Number of partitions was set to an invalid non-positive value.");
        }
        if (replicas > 1) {
            throw new Topic.Rejected(ErrorCode.INVALID_REPLICATION_FACTOR, "Unable to replicate the partition "
                    + replicas + " time(s): The target replication factor of " + replicas
                    + " cannot be reached because only 1 broker(s) are registered or some brokers have all their log"
                    + " directories cordoned.");
        }
        return build(name, partitions == -1 ? defaultPartitions : partitions);
    }

    /** 수동 배치 - 파티션 번호 → 브로커 목록, 요청 순서 그대로 */
    Topic plan(String name, List<Map.Entry<Integer, List<Integer>>> assignments) {
        Set<Integer> seen = new HashSet<>();
        OptionalInt replicas = OptionalInt.empty();
        for (Map.Entry<Integer, List<Integer>> assignment : assignments) {
            if (!seen.add(assignment.getKey())) {
                throw new Topic.Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                        "Found multiple manual partition assignments for partition " + assignment.getKey());
            }
            checkAssignment(assignment.getValue(), replicas);
            replicas = OptionalInt.of(assignment.getValue().size());
        }
        for (int i = 0; i < seen.size(); i++) {
            if (!seen.contains(i)) {
                throw new Topic.Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                        "partitions should be a consecutive 0-based integer sequence");
            }
        }
        return build(name, seen.size());
    }

    private void checkAssignment(List<Integer> brokers, OptionalInt previous) {
        if (brokers.isEmpty()) {
            throw assignment("includes an empty replica list.");
        }
        Integer last = null;
        for (int broker : brokers.stream().sorted().toList()) {
            if (broker != nodeId) {
                throw assignment("includes broker " + broker + ", but no such broker is registered.");
            }
            if (last != null && last == broker) {
                throw assignment("includes the broker " + broker + " more than once.");
            }
            last = broker;
        }
        if (previous.isPresent() && previous.getAsInt() != brokers.size()) {
            throw assignment("includes a partition with " + brokers.size() + " replica(s), but this is not consistent"
                    + " with previous partitions, which have " + previous.getAsInt() + " replica(s).");
        }
    }

    private static Topic.Rejected assignment(String rest) {
        return new Topic.Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "The manual partition assignment " + rest);
    }

    private Topic build(String name, int partitions) {
        try {
            return open(new MetadataLog.TopicEntry(name, Uuids.random(), partitions, System.currentTimeMillis()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 저장이 끝난 토픽만 목록에 */
    void add(Topic topic) {
        try {
            metadata.addTopic(new MetadataLog.TopicEntry(topic.name(), topic.id(), topic.partitions().size(),
                    topic.createdAt()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        put(topic);
    }

    private void put(Topic topic) {
        byName.put(topic.name(), topic);
        byId.put(topic.id(), topic);
    }

    /**
     * 기동 옵션 --topic 과 자동 생성 - 규칙은 요청으로 만들 때와 같음
     *
     * @param partitions -1 이면 기본 개수
     */
    public synchronized void create(String name, int partitions) {
        checkName(name);
        add(plan(name, partitions, 1));
    }

    /** 데이터 폴더까지 닫음 - 하나가 실패해도 나머지는 마저 */
    @Override
    public void close() {
        for (Topic topic : byName.values()) {
            for (Topic.Partition partition : topic.partitions()) {
                try {
                    partition.log().close();
                } catch (IOException e) {
                    topic.logFailure(partition, "닫기", e);
                }
            }
        }
        try {
            metadata.close();
        } catch (IOException e) {
            System.err.println("[aqua-kafka] 데이터 폴더 닫기 실패: " + e);
        }
    }
}
