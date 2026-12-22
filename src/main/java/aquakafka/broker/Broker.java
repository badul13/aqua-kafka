package aquakafka.broker;

import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.group.GroupConfig;
import aquakafka.group.GroupCoordinator;
import aquakafka.group.GroupInfo;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.MetadataLog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/** 요청 본문 → 응답 본문 - 규칙은 KafkaApis·ControllerApis (4.3.0), 처리 스레드 여럿이 동시에 호출 */
public final class Broker implements AutoCloseable {

    /**
     * @param host 클라이언트에게 알려 주는 주소 - 첫 접속 뒤에는 이 주소로 다시 접속
     */
    public record Config(int nodeId, String clusterId, String host, int port, boolean autoCreateTopics) {
    }

    private static final Pattern SOFTWARE = Pattern.compile("[a-zA-Z0-9](?:[a-zA-Z0-9\\-.]*[a-zA-Z0-9])?");

    /** 권한 검사 없음 - 가능한 동작 전부, AclOperation 번호 자리의 비트 (AclEntry.supportedOperations) */
    private static final int TOPIC_OPERATIONS = bits(3, 4, 5, 6, 7, 8, 10, 11);
    private static final int CLUSTER_OPERATIONS = bits(5, 7, 8, 9, 10, 11, 12);
    private static final int GROUP_OPERATIONS = bits(3, 6, 8, 10, 11);

    private static final int MAX_PARTITIONS_PER_REQUEST = 10_000;
    /** 한 요청으로 여러 멤버를 빼는 첫 버전 */
    private static final int LEAVE_MANY_VERSION = 3;

    private final Config config;
    private final Topics topics;
    private final MetadataLog metadata;
    private final ProduceHandler produce;
    private final FetchHandler fetch;
    private final ListOffsetsHandler listOffsets;
    private final GroupCoordinator groups;
    private final GroupHandler groupHandler;

    /** 저장된 그룹까지 불러옴 */
    public Broker(Config config, Topics topics, MetadataLog metadata, GroupConfig groupConfig) {
        this.config = config;
        this.topics = topics;
        this.metadata = metadata;
        produce = new ProduceHandler(topics);
        fetch = new FetchHandler(topics);
        listOffsets = new ListOffsetsHandler(topics);
        groups = new GroupCoordinator(groupConfig);
        groupHandler = new GroupHandler(config, topics, groups);
        topics.watch(topic -> {
            if (topic.name().equals(TopicNames.CONSUMER_OFFSETS)) {
                groups.open(topic.partitions().stream().map(Topic.Partition::log).toList());
            }
        });
    }

    public Config config() {
        return config;
    }

    public Topics topics() {
        return topics;
    }

    /** 컨슈머 그룹의 지금 모습 - 이름순 */
    public List<GroupInfo> groups() {
        return groups.groups();
    }

    /** 그룹의 시간 재기를 멈춤 - 토픽은 연 쪽에서 닫음 */
    @Override
    public void close() {
        groups.close();
    }

    /**
     * @param body       해석한 본문 - 모르는 버전의 ApiVersions 면 null
     * @param clientHost 요청을 보낸 주소 - "/127.0.0.1" 모양
     * @param reading    Fetch 가 읽으려는 자리를 받을 곳 - 새 메시지를 기다리기 전에 호출
     * @return 새 메시지나 다른 멤버를 기다리는 요청만 나중에 끝남 - 처리 스레드를 붙잡지 않음
     */
    public CompletableFuture<Struct> handle(RequestHeader header, Struct body, String clientHost,
                                            Consumer<List<ReadPosition>> reading) {
        int version = header.version();
        return switch (header.api()) {
            case PRODUCE -> completedFuture(produce.handle(header, body));
            case FETCH -> fetch.handle(body, reading);
            case LIST_OFFSETS -> completedFuture(listOffsets.handle(version, body));
            case METADATA -> completedFuture(metadata(version, body));
            case API_VERSIONS -> completedFuture(apiVersions(header, body));
            case CREATE_TOPICS -> completedFuture(createTopics(body));
            case INIT_PRODUCER_ID -> completedFuture(initProducerId(body));
            case FIND_COORDINATOR -> completedFuture(groupHandler.findCoordinator(version, body));
            case JOIN_GROUP -> groups.join(version, header.clientId(), clientHost, body);
            case SYNC_GROUP -> groups.sync(version, body);
            case HEARTBEAT -> completedFuture(groups.heartbeat(body));
            case LEAVE_GROUP -> completedFuture(leaveGroup(version, body));
            case OFFSET_COMMIT -> completedFuture(groupHandler.commit(version, body));
            case OFFSET_FETCH -> completedFuture(groupHandler.fetch(version, body));
            case OFFSET_DELETE -> completedFuture(groupHandler.delete(body));
            case DESCRIBE_GROUPS -> completedFuture(describeGroups(version, body));
            case LIST_GROUPS -> completedFuture(new Struct().error(ErrorCode.NONE)
                    .set("Groups", groups.list(body.strings("StatesFilter"), body.strings("TypesFilter"))));
            case DELETE_GROUPS -> completedFuture(new Struct()
                    .set("Results", groups.deleteGroups(body.strings("GroupsNames"))));
        };
    }

    /** 옛 버전은 멤버 하나 - 그 멤버의 결과가 응답 전체의 결과 */
    private Struct leaveGroup(int version, Struct body) {
        if (version >= LEAVE_MANY_VERSION) {
            return groups.leave(body);
        }
        Struct response = groups.leave(new Struct().set("GroupId", body.string("GroupId"))
                .set("Members", List.of(new Struct().set("MemberId", body.string("MemberId"))
                        .set("GroupInstanceId", null))));
        return new Struct().set("ErrorCode", (short) response.firstError());
    }

    private Struct describeGroups(int version, Struct body) {
        List<Struct> described = groups.describe(version, body.strings("Groups"));
        if (body.bool("IncludeAuthorizedOperations")) {
            described.stream().filter(group -> group.int16("ErrorCode") == 0)
                    .forEach(group -> group.set("AuthorizedOperations", GROUP_OPERATIONS));
        }
        return new Struct().set("Groups", described);
    }

    /** acks=0 인 Produce - 클라이언트가 응답을 기다리지 않음 */
    public static boolean expectsResponse(RequestHeader header, Struct body) {
        return header.api() != Api.PRODUCE || body.int16("Acks") != 0;
    }

    /** 트랜잭션 없음 - 중복 방지용 번호만 발급 */
    private Struct initProducerId(Struct body) {
        if (body.string("TransactionalId") != null) {
            return new Struct().error(ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED)
                    .set("ProducerEpoch", (short) -1);
        }
        if (body.int64("ProducerId") == -1 != (body.int16("ProducerEpoch") == -1)) {
            return new Struct().error(ErrorCode.INVALID_REQUEST).set("ProducerEpoch", (short) -1);
        }
        try {
            return new Struct().error(ErrorCode.NONE).set("ProducerId", metadata.nextProducerId());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Struct apiVersions(RequestHeader header, Struct body) {
        if (header.unsupportedVersion()) {
            // 자기 범위만 알려 줌 - 클라이언트가 맞는 버전으로 다시 물음 (KIP-511)
            return new Struct().error(ErrorCode.UNSUPPORTED_VERSION).set("ApiKeys", List.of(range(Api.API_VERSIONS)));
        }
        if (header.version() >= 3 && !(SOFTWARE.matcher(body.string("ClientSoftwareName")).matches()
                && SOFTWARE.matcher(body.string("ClientSoftwareVersion")).matches())) {
            return new Struct().error(ErrorCode.INVALID_REQUEST);
        }
        List<Struct> ranges = new ArrayList<>();
        for (Api api : Api.values()) {
            ranges.add(range(api));
        }
        return new Struct().error(ErrorCode.NONE).set("ApiKeys", ranges);
    }

    private static Struct range(Api api) {
        // 실제로는 3부터 - 0 이 없으면 librdkafka 가 쓰기를 포기 (KAFKA-18659)
        int minVersion = api == Api.PRODUCE ? 0 : api.minVersion();
        return new Struct().set("ApiKey", (short) api.key()).set("MinVersion", (short) minVersion)
                .set("MaxVersion", (short) api.maxVersion());
    }

    private Struct metadata(int version, Struct body) {
        List<Struct> requested = body.structs("Topics");
        // v0 은 null 을 못 보내서 빈 목록이 "전체"
        boolean all = requested == null || version == 0 && requested.isEmpty();
        List<Struct> found = new ArrayList<>();
        if (all) {
            topics.all().forEach(topic -> found.add(describe(topic)));
        } else {
            ErrorCode problem = checkRequested(version, requested);
            if (problem != null) {
                return metadataError(requested, problem);
            }
            lookUp(requested, body.bool("AllowAutoTopicCreation"), found);
        }
        if (body.bool("IncludeTopicAuthorizedOperations")) {
            for (Struct topic : found) {
                if (topic.string("Name") != null) {
                    topic.set("TopicAuthorizedOperations", TOPIC_OPERATIONS);
                }
            }
        }
        Struct response = new Struct()
                .set("Brokers", List.of(new Struct().set("NodeId", config.nodeId()).set("Host", config.host())
                        .set("Port", config.port())))
                .set("ClusterId", config.clusterId())
                .set("ControllerId", config.nodeId())
                .set("Topics", found);
        if (body.bool("IncludeClusterAuthorizedOperations")) {
            response.set("ClusterAuthorizedOperations", CLUSTER_OPERATIONS);
        }
        return response;
    }

    /**
     * 문제없으면 null
     * v10·11 은 자리만 있고 쓰지 못하는 버전 - 번호 조회는 v12 부터
     */
    private static ErrorCode checkRequested(int version, List<Struct> requested) {
        boolean anyId = requested.stream().anyMatch(topic -> !topic.uuid("TopicId").equals(Uuids.ZERO));
        boolean anyNull = requested.stream().anyMatch(topic -> topic.string("Name") == null);
        if (version < 12) {
            return anyId || anyNull ? ErrorCode.INVALID_REQUEST : null;
        }
        // 번호도 이름도 없는 요청 - KafkaApis 처리 중 예외와 같은 코드
        return anyNull && !anyId ? ErrorCode.UNKNOWN_SERVER_ERROR : null;
    }

    private static Struct metadataError(List<Struct> requested, ErrorCode error) {
        List<Struct> results = new ArrayList<>();
        for (Struct topic : requested) {
            String name = topic.string("Name");
            results.add(new Struct().error(error).set("Name", name == null ? "" : name)
                    .set("TopicId", topic.uuid("TopicId")));
        }
        return new Struct().set("Topics", results).error(error);
    }

    private void lookUp(List<Struct> requested, boolean allowCreate, List<Struct> found) {
        Set<UUID> ids = new LinkedHashSet<>();
        requested.forEach(topic -> ids.add(topic.uuid("TopicId")));
        ids.remove(Uuids.ZERO);
        if (!ids.isEmpty()) {
            // 번호가 하나라도 있으면 이름은 보지 않음
            for (UUID id : ids) {
                Topic topic = topics.get(id);
                found.add(topic != null ? describe(topic)
                        : new Struct().error(ErrorCode.UNKNOWN_TOPIC_ID).set("Name", null).set("TopicId", id));
            }
            return;
        }
        Set<String> names = new LinkedHashSet<>();
        requested.forEach(topic -> names.add(topic.string("Name")));
        List<Struct> missing = new ArrayList<>();
        for (String name : names) {
            Topic topic = topics.get(name);
            if (topic != null) {
                found.add(describe(topic));
            } else {
                missing.add(missing(name, allowCreate && config.autoCreateTopics()));
            }
        }
        found.addAll(missing);
    }

    /** 자동 생성해도 이번 응답은 "없음" - 클라이언트가 다시 물을 때부터 보임 (AutoTopicCreationManager) */
    private Struct missing(String name, boolean create) {
        ErrorCode error = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
        if (TopicNames.problem(name) != null) {
            error = ErrorCode.INVALID_TOPIC_EXCEPTION;
        } else if (create) {
            try {
                topics.create(name, name.equals(TopicNames.CONSUMER_OFFSETS)
                        ? groups.config().offsetsPartitions() : -1);
            } catch (Topic.Rejected ignored) {
                // 비슷한 이름과 겹침 - 응답은 그대로 (AutoTopicCreationManager)
            }
        }
        return new Struct().error(error).set("Name", name).set("IsInternal", TopicNames.internal(name));
    }

    private static Struct describe(Topic topic) {
        List<Struct> partitions = new ArrayList<>();
        for (Topic.Partition partition : topic.partitions()) {
            partitions.add(new Struct().error(ErrorCode.NONE)
                    .set("PartitionIndex", partition.index())
                    .set("LeaderId", partition.leader())
                    .set("LeaderEpoch", partition.leaderEpoch())
                    .set("ReplicaNodes", partition.replicas())
                    .set("IsrNodes", partition.isr()));
        }
        return new Struct().error(ErrorCode.NONE).set("Name", topic.name()).set("TopicId", topic.id())
                .set("IsInternal", TopicNames.internal(topic.name())).set("Partitions", partitions);
    }

    private Struct createTopics(Struct body) {
        Map<String, Struct> requested = new LinkedHashMap<>();
        Set<String> duplicates = new LinkedHashSet<>();
        for (Struct topic : body.structs("Topics")) {
            if (requested.put(topic.string("Name"), topic) != null) {
                duplicates.add(topic.string("Name"));
            }
        }
        duplicates.forEach(requested::remove);
        boolean metadataLog = requested.remove(TopicNames.CLUSTER_METADATA) != null;
        if (partitionCount(requested.values()) > MAX_PARTITIONS_PER_REQUEST) {
            // 요청 전체 거절 - 문제없는 토픽도 함께
            return new Struct().set("Topics", body.structs("Topics").stream()
                    .map(topic -> failed(topic.string("Name"), ErrorCode.POLICY_VIOLATION,
                            "Excessively large number of partitions per request.")).toList());
        }
        List<Struct> results = create(requested.values(), body.bool("ValidateOnly"));
        duplicates.forEach(name -> results.add(failed(name, ErrorCode.INVALID_REQUEST, "Duplicate topic name.")));
        if (metadataLog) {
            results.add(failed(TopicNames.CLUSTER_METADATA, ErrorCode.INVALID_REQUEST,
                    "Creation of internal topic " + TopicNames.CLUSTER_METADATA + " is prohibited."));
        }
        return new Struct().set("Topics", results);
    }

    private long partitionCount(Collection<Struct> requested) {
        long total = 0;
        for (Struct topic : requested) {
            int assigned = topic.structs("Assignments").size();
            int partitions = topic.int32("NumPartitions");
            total += assigned > 0 ? assigned : partitions == -1 ? topics.defaultPartitions() : Math.max(0, partitions);
        }
        return total;
    }

    private List<Struct> create(Collection<Struct> requested, boolean validateOnly) {
        List<Struct> results = new ArrayList<>();
        // 이름 확인부터 추가까지 한 묶음 - 다른 처리 스레드의 같은 이름 생성 차단
        synchronized (topics) {
            List<Topic> planned = new ArrayList<>();
            for (Struct topic : requested) {
                try {
                    Topic created = plan(topic);
                    planned.add(created);
                    results.add(created(created));
                } catch (Topic.Rejected e) {
                    results.add(failed(topic.string("Name"), e.error(), e.getMessage()));
                }
            }
            if (!validateOnly) {
                planned.forEach(topics::add);
            }
        }
        return results;
    }

    private Topic plan(Struct request) {
        String name = request.string("Name");
        topics.checkName(name);
        checkConfigs(request.structs("Configs"));
        int partitions = request.int32("NumPartitions");
        int replicas = request.int16("ReplicationFactor");
        List<Struct> assignments = request.structs("Assignments");
        if (assignments.isEmpty()) {
            return topics.plan(name, partitions, replicas);
        }
        if (replicas != -1) {
            throw new Topic.Rejected(ErrorCode.INVALID_REQUEST,
                    "A manual partition assignment was specified, but replication factor was not set to -1.");
        }
        if (partitions != -1) {
            throw new Topic.Rejected(ErrorCode.INVALID_REQUEST,
                    "A manual partition assignment was specified, but numPartitions was not set to -1.");
        }
        List<Map.Entry<Integer, List<Integer>>> plan = new ArrayList<>();
        assignments.forEach(a -> plan.add(Map.entry(a.int32("PartitionIndex"), a.int32s("BrokerIds"))));
        return topics.plan(name, plan);
    }

    /** 지원하는 토픽 설정 없음 - 받아 놓고 무시하면 적용된 줄 알게 되므로 모르는 설정으로 거절 */
    private static void checkConfigs(List<Struct> configs) {
        List<String> nulls = configs.stream().filter(c -> c.string("Value") == null).map(c -> c.string("Name"))
                .toList();
        if (!nulls.isEmpty()) {
            throw new Topic.Rejected(ErrorCode.INVALID_CONFIG,
                    "Null value not supported for topic configs: " + String.join(",", nulls));
        }
        if (!configs.isEmpty()) {
            throw new Topic.Rejected(ErrorCode.INVALID_CONFIG,
                    "Unknown topic config name: " + configs.getFirst().string("Name"));
        }
    }

    private static Struct created(Topic topic) {
        return new Struct().set("Name", topic.name()).set("TopicId", topic.id()).error(ErrorCode.NONE)
                .set("ErrorMessage", null).set("NumPartitions", topic.partitions().size())
                .set("ReplicationFactor", (short) topic.partitions().getFirst().replicas().size());
    }

    private static Struct failed(String name, ErrorCode error, String message) {
        return new Struct().set("Name", name).error(error).set("ErrorMessage", message);
    }

    private static int bits(int... positions) {
        int bits = 0;
        for (int position : positions) {
            bits |= 1 << position;
        }
        return bits;
    }
}
