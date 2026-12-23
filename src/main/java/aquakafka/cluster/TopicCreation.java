package aquakafka.cluster;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.KeyValue;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;

/** CreateTopics 요청 하나의 검사와 배치 - 토픽마다 따로 성공하거나 거절 (ReplicationControlManager.createTopics) */
final class TopicCreation {

    private static final int MAX_PARTITIONS_PER_REQUEST = 10_000;
    private static final int DEFAULT_REPLICAS = 1;

    /** @param records 저장할 기록 - 만들 것이 없으면 빈 목록 */
    record Plan(Struct response, List<KeyValue> records) {
    }

    private final ClusterImage image;
    private final int defaultPartitions;
    private final boolean ignoresCase;

    /** @param ignoresCase 대소문자만 다른 폴더가 겹치는 파일 시스템 */
    TopicCreation(ClusterImage image, int defaultPartitions, boolean ignoresCase) {
        this.image = image;
        this.defaultPartitions = defaultPartitions;
        this.ignoresCase = ignoresCase;
    }

    Plan plan(Struct request) {
        Map<String, Struct> requested = new LinkedHashMap<>();
        Set<String> duplicates = new LinkedHashSet<>();
        for (Struct topic : request.structs("Topics")) {
            if (requested.put(topic.string("Name"), topic) != null) {
                duplicates.add(topic.string("Name"));
            }
        }
        duplicates.forEach(requested::remove);
        boolean metadataLog = requested.remove(TopicNames.CLUSTER_METADATA) != null;
        if (partitionCount(requested.values()) > MAX_PARTITIONS_PER_REQUEST) {
            // 요청 전체 거절 - 문제없는 토픽도 함께
            return new Plan(new Struct().set("Topics", request.structs("Topics").stream()
                    .map(topic -> failed(topic.string("Name"), ErrorCode.POLICY_VIOLATION,
                            "Excessively large number of partitions per request.")).toList()), List.of());
        }
        List<KeyValue> records = new ArrayList<>();
        List<Struct> results = new ArrayList<>();
        requested.forEach((name, topic) -> {
            try {
                ClusterImage.TopicInfo created = plan(name, topic);
                records.addAll(created.records());
                results.add(created(created));
            } catch (Rejected e) {
                results.add(failed(name, e.error(), e.getMessage()));
            }
        });
        duplicates.forEach(name -> results.add(failed(name, ErrorCode.INVALID_REQUEST, "Duplicate topic name.")));
        if (metadataLog) {
            results.add(failed(TopicNames.CLUSTER_METADATA, ErrorCode.INVALID_REQUEST,
                    "Creation of internal topic " + TopicNames.CLUSTER_METADATA + " is prohibited."));
        }
        return new Plan(new Struct().set("Topics", results), request.bool("ValidateOnly") ? List.of() : records);
    }

    private long partitionCount(Collection<Struct> requested) {
        long total = 0;
        for (Struct topic : requested) {
            int assigned = topic.structs("Assignments").size();
            int partitions = topic.int32("NumPartitions");
            total += assigned > 0 ? assigned : partitions == -1 ? defaultPartitions : Math.max(0, partitions);
        }
        return total;
    }

    private ClusterImage.TopicInfo plan(String name, Struct request) {
        checkName(name);
        checkConfigs(request.structs("Configs"));
        int partitions = request.int32("NumPartitions");
        int replicas = request.int16("ReplicationFactor");
        List<Struct> assignments = request.structs("Assignments");
        if (assignments.isEmpty()) {
            return build(name, place(partitions, replicas), false);
        }
        if (replicas != -1) {
            throw new Rejected(ErrorCode.INVALID_REQUEST,
                    "A manual partition assignment was specified, but replication factor was not set to -1.");
        }
        if (partitions != -1) {
            throw new Rejected(ErrorCode.INVALID_REQUEST,
                    "A manual partition assignment was specified, but numPartitions was not set to -1.");
        }
        return build(name, assigned(assignments), true);
    }

    private void checkName(String name) {
        // 이미 있음이 가장 우선 - 이름 검사 결과를 덮어씀
        if (image.topic(name) != null) {
            throw new Rejected(ErrorCode.TOPIC_ALREADY_EXISTS, "Topic '" + name + "' already exists.");
        }
        String unified = TopicNames.unified(name);
        for (ClusterImage.TopicInfo topic : image.topics()) {
            String other = topic.name();
            if (TopicNames.unified(other).equals(unified)) {
                throw new Rejected(ErrorCode.INVALID_TOPIC_EXCEPTION,
                        "Topic '" + name + "' collides with existing topic: " + other);
            }
            if (ignoresCase && other.equalsIgnoreCase(name)) {
                // 폴더가 하나로 겹쳐 두 토픽의 메시지가 섞임
                throw new Rejected(ErrorCode.INVALID_TOPIC_EXCEPTION,
                        "Topic '" + name + "' shares its folder with existing topic: " + other);
            }
        }
        String problem = TopicNames.problem(name);
        if (problem != null) {
            throw new Rejected(ErrorCode.INVALID_TOPIC_EXCEPTION, problem);
        }
    }

    /** 지원하는 토픽 설정 없음 - 받아 놓고 무시하면 적용된 줄 알게 되므로 모르는 설정으로 거절 */
    private static void checkConfigs(List<Struct> configs) {
        List<String> nulls = configs.stream().filter(c -> c.string("Value") == null).map(c -> c.string("Name"))
                .toList();
        if (!nulls.isEmpty()) {
            throw new Rejected(ErrorCode.INVALID_CONFIG,
                    "Null value not supported for topic configs: " + String.join(",", nulls));
        }
        if (!configs.isEmpty()) {
            throw new Rejected(ErrorCode.INVALID_CONFIG,
                    "Unknown topic config name: " + configs.getFirst().string("Name"));
        }
    }

    /**
     * 자동 배치
     *
     * @param partitions -1 이면 기본 개수
     * @param replicas   -1 이면 기본 사본 수
     */
    private List<List<Integer>> place(int partitions, int replicas) {
        if (replicas < -1 || replicas == 0) {
            throw new Rejected(ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Replication factor must be larger than 0, or -1 to use the default value.");
        }
        if (partitions < -1 || partitions == 0) {
            throw new Rejected(ErrorCode.INVALID_PARTITIONS,
                    "Number of partitions was set to an invalid non-positive value.");
        }
        return Placement.of(image.members(), partitions == -1 ? defaultPartitions : partitions,
                replicas == -1 ? DEFAULT_REPLICAS : replicas);
    }

    /** 수동 배치 - 검사는 요청 순서, 결과는 파티션 번호 순서 */
    private List<List<Integer>> assigned(List<Struct> assignments) {
        Map<Integer, List<Integer>> placed = new TreeMap<>();
        OptionalInt replicas = OptionalInt.empty();
        for (Struct assignment : assignments) {
            List<Integer> brokers = assignment.int32s("BrokerIds");
            int partition = assignment.int32("PartitionIndex");
            if (placed.put(partition, brokers) != null) {
                throw new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                        "Found multiple manual partition assignments for partition " + partition);
            }
            checkAssignment(brokers, replicas);
            replicas = OptionalInt.of(brokers.size());
        }
        for (int i = 0; i < placed.size(); i++) {
            if (!placed.containsKey(i)) {
                throw new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                        "partitions should be a consecutive 0-based integer sequence");
            }
        }
        return List.copyOf(placed.values());
    }

    private void checkAssignment(List<Integer> brokers, OptionalInt previous) {
        if (brokers.isEmpty()) {
            throw assignment("includes an empty replica list.");
        }
        Set<Integer> seen = new HashSet<>();
        for (int broker : brokers.stream().sorted().toList()) {
            if (image.member(broker) == null) {
                throw assignment("includes broker " + broker + ", but no such broker is registered.");
            }
            if (!seen.add(broker)) {
                throw assignment("includes the broker " + broker + " more than once.");
            }
        }
        if (previous.isPresent() && previous.getAsInt() != brokers.size()) {
            throw assignment("includes a partition with " + brokers.size() + " replica(s), but this is not consistent"
                    + " with previous partitions, which have " + previous.getAsInt() + " replica(s).");
        }
    }

    private static Rejected assignment(String rest) {
        return new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "The manual partition assignment " + rest);
    }

    /** 켜진 사본이 처음부터 isr, 그중 첫 번째가 리더 */
    private ClusterImage.TopicInfo build(String name, List<List<Integer>> placed, boolean manual) {
        if (placed.getFirst().size() > 1) {
            throw new Rejected(manual ? ErrorCode.INVALID_REPLICA_ASSIGNMENT : ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Replication is not supported yet.");
        }
        List<ClusterImage.Partition> partitions = new ArrayList<>();
        for (List<Integer> replicas : placed) {
            int index = partitions.size();
            List<Integer> isr = replicas.stream().filter(id -> image.member(id).active()).toList();
            if (isr.isEmpty()) {
                throw new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "All brokers specified in the manual partition"
                        + " assignment for partition " + index + " are fenced or in controlled shutdown.");
            }
            partitions.add(new ClusterImage.Partition(index, List.copyOf(replicas), isr, isr.getFirst(), 0, 0));
        }
        return new ClusterImage.TopicInfo(name, Uuids.random(), 0, partitions);
    }

    private static Struct created(ClusterImage.TopicInfo topic) {
        return new Struct().set("Name", topic.name()).set("TopicId", topic.id()).error(ErrorCode.NONE)
                .set("ErrorMessage", null).set("NumPartitions", topic.partitions().size())
                .set("ReplicationFactor", (short) topic.partitions().getFirst().replicas().size());
    }

    private static Struct failed(String name, ErrorCode error, String message) {
        return new Struct().set("Name", name).error(error).set("ErrorMessage", message);
    }
}
