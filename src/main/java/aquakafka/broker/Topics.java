package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Uuids;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * 토픽 목록 - 메모리에만, 재시작하면 사라짐
 * 읽기는 아무 스레드나, 이름 확인부터 추가까지는 이 객체의 락 안에서
 */
public final class Topics {

    private final int nodeId;
    private final int defaultPartitions;
    private final Map<String, Topic> byName = new ConcurrentSkipListMap<>();

    public Topics(int nodeId, int defaultPartitions) {
        this.nodeId = nodeId;
        this.defaultPartitions = defaultPartitions;
    }

    /** 이름순 */
    public List<Topic> all() {
        return List.copyOf(byName.values());
    }

    Topic get(String name) {
        return byName.get(name);
    }

    Topic get(UUID id) {
        return byName.values().stream().filter(topic -> topic.id().equals(id)).findFirst().orElse(null);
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
        List<Topic.Partition> list = new ArrayList<>(partitions);
        for (int i = 0; i < partitions; i++) {
            list.add(new Topic.Partition(i, nodeId, 0, List.of(nodeId), List.of(nodeId)));
        }
        return new Topic(name, Uuids.random(), System.currentTimeMillis(), List.copyOf(list));
    }

    void add(Topic topic) {
        byName.put(topic.name(), topic);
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
}
