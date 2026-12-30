package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;
import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.ClusterInfo;
import aquakafka.cluster.Controller;
import aquakafka.cluster.ControllerClient;
import aquakafka.cluster.TopicDeletion;
import aquakafka.cluster.TopicNames;
import aquakafka.group.GroupConfig;
import aquakafka.group.GroupCoordinator;
import aquakafka.group.GroupInfo;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.raft.Quorum;
import aquakafka.replica.Replica;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** 요청 본문 → 응답 본문 - 규칙은 KafkaApis·ControllerApis (4.3.0), 처리 스레드 여럿이 동시에 호출 */
public final class Broker implements AutoCloseable {

    /**
     * @param host            클라이언트에게 알려 주는 주소 - 첫 접속 뒤에는 이 주소로 다시 접속
     * @param offsetsReplicas __consumer_offsets 의 사본 수
     * @param given           직접 정한 브로커 설정 - Kafka 의 설정 이름 → 값
     */
    public record Config(int nodeId, String clusterId, String host, int port, boolean autoCreateTopics,
                         int offsetsReplicas, Map<String, String> given) {
    }

    private static final Pattern SOFTWARE = Pattern.compile("[a-zA-Z0-9](?:[a-zA-Z0-9\\-.]*[a-zA-Z0-9])?");

    /** 권한 검사 없음 - 가능한 동작 전부, AclOperation 번호 자리의 비트 (AclEntry.supportedOperations) */
    private static final int TOPIC_OPERATIONS = bits(3, 4, 5, 6, 7, 8, 10, 11);
    private static final int CLUSTER_OPERATIONS = bits(5, 7, 8, 9, 10, 11, 12);
    private static final int GROUP_OPERATIONS = bits(3, 6, 8, 10, 11);

    /** 컨트롤러의 답을 기다리는 시간 (request.timeout.ms) */
    private static final int CONTROLLER_TIMEOUT = 30_000;
    /** 한 요청으로 여러 멤버를 빼는 첫 버전 */
    private static final int LEAVE_MANY_VERSION = 3;

    private final Config config;
    private final Topics topics;
    private final Controller controller;
    private final ControllerClient requests;
    private final Lifecycle lifecycle;
    private final ProducerIds producerIds;
    /** 자동 생성을 부탁하고 아직 답을 못 받은 토픽 */
    private final Set<String> creating = ConcurrentHashMap.newKeySet();
    private final ProduceHandler produce;
    private final FetchHandler fetch;
    private final ListOffsetsHandler listOffsets;
    private final LeaderEpochHandler leaderEpochs;
    private final DescribeConfigsHandler configs;
    private final GroupCoordinator groups;
    private final GroupHandler groupHandler;

    /** @param requests 컨트롤러에게 부탁할 때 쓰는 접속 */
    Broker(Config config, Topics topics, Controller controller, ControllerClient requests, Lifecycle lifecycle,
           GroupConfig groupConfig) {
        this.config = config;
        this.topics = topics;
        this.controller = controller;
        this.requests = requests;
        this.lifecycle = lifecycle;
        producerIds = new ProducerIds(() -> requests.send(Api.ALLOCATE_PRODUCER_IDS, new Struct()
                .set(BROKER_ID, config.nodeId()).set(BROKER_EPOCH, lifecycle.epoch()), CONTROLLER_TIMEOUT));
        produce = new ProduceHandler(topics);
        fetch = new FetchHandler(topics);
        listOffsets = new ListOffsetsHandler(topics);
        leaderEpochs = new LeaderEpochHandler(topics);
        configs = new DescribeConfigsHandler(topics, config.given());
        groups = new GroupCoordinator(groupConfig);
        groupHandler = new GroupHandler(topics, groups, this::create);
    }

    /** 컨트롤러가 정한 새 모습 */
    void update(ClusterImage image) {
        topics.update(image, this::changed, this::deleted);
    }

    private void changed(Topic topic) {
        if (topic.name().equals(TopicNames.CONSUMER_OFFSETS)) {
            Map<Integer, Replica> led = new HashMap<>();
            topic.partitions().stream().filter(Topic.Partition::leading).forEach(partition ->
                    partition.stored().ifPresent(replica -> led.put(partition.index(), replica)));
            groups.open(topic.partitions().size(), led);
        }
    }

    private void deleted(List<Topic> gone) {
        Map<String, UUID> ids = gone.stream().collect(Collectors.toMap(Topic::name, Topic::id));
        if (ids.containsKey(TopicNames.CONSUMER_OFFSETS)) {
            groups.clear();
        }
        groups.forgetTopics(ids);
    }

    public Config config() {
        return config;
    }

    public Topics topics() {
        return topics;
    }

    /** 이 브로커가 아는 클러스터의 지금 모습 */
    public ClusterInfo cluster() {
        return controller.info();
    }

    /** 컨슈머 그룹의 지금 모습 - 이름순 */
    public List<GroupInfo> groups() {
        return groups.groups();
    }

    /** 기다리던 일을 멈춤 - 메시지는 연 쪽에서 닫음 */
    @Override
    public void close() {
        fetch.close();
        groups.close();
    }

    /**
     * @param body       해석한 본문 - 모르는 버전의 ApiVersions 면 빈 본문
     * @param clientHost 요청을 보낸 주소 - "/127.0.0.1" 모양
     * @param reading    Fetch 가 읽으려는 자리를 받을 곳 - 새 메시지를 기다리기 전에 호출
     * @return 새 메시지, 다른 멤버, 컨트롤러를 기다리는 요청만 나중에 끝남 - 처리 스레드를 붙잡지 않음
     */
    public CompletableFuture<Struct> handle(RequestHeader header, Struct body, String clientHost,
                                            Consumer<List<ReadPosition>> reading) {
        if (header.api().internal() || header.api() == Api.FETCH && Quorum.asksMetadata(body)) {
            return controller.handle(header.api(), body);
        }
        // 클러스터에 참여하기 전에 온 요청은 참여한 뒤에
        return lifecycle.ready().thenCompose(ready -> answer(header, body, clientHost, reading));
    }

    private CompletableFuture<Struct> answer(RequestHeader header, Struct body, String clientHost,
                                             Consumer<List<ReadPosition>> reading) {
        int version = header.version();
        return switch (header.api()) {
            case PRODUCE -> produce.handle(header, body);
            case FETCH -> fetch.handle(version, body, reading);
            case LIST_OFFSETS -> completedFuture(listOffsets.handle(version, body));
            case OFFSET_FOR_LEADER_EPOCH -> completedFuture(leaderEpochs.handle(body));
            case METADATA -> completedFuture(metadata(version, body));
            case API_VERSIONS -> completedFuture(apiVersions(header, body));
            case CREATE_TOPICS -> createTopics(header, body, clientHost);
            case CREATE_PARTITIONS -> createPartitions(header, body, clientHost);
            case DELETE_TOPICS -> deleteTopics(header, body, clientHost);
            case DESCRIBE_CONFIGS -> completedFuture(configs.handle(body));
            case INIT_PRODUCER_ID -> initProducerId(body);
            case FIND_COORDINATOR -> completedFuture(groupHandler.findCoordinator(version, body));
            case JOIN_GROUP -> groups.join(version, header.clientId(), clientHost, body);
            case SYNC_GROUP -> groups.sync(version, body);
            case HEARTBEAT -> completedFuture(groups.heartbeat(body));
            case LEAVE_GROUP -> leaveGroup(version, body);
            case OFFSET_COMMIT -> groupHandler.commit(version, body);
            case OFFSET_FETCH -> groupHandler.fetch(version, body);
            case OFFSET_DELETE -> groupHandler.delete(body);
            case DESCRIBE_GROUPS -> completedFuture(describeGroups(version, body));
            case LIST_GROUPS -> completedFuture(groups.list(body.strings(STATES_FILTER),
                    body.strings(TYPES_FILTER)));
            case DELETE_GROUPS -> groups.deleteGroups(body.strings(GROUPS_NAMES))
                    .thenApply(results -> new Struct().set(RESULTS, results));
            // 컨트롤러가 처리
            case VOTE, BEGIN_QUORUM_EPOCH, END_QUORUM_EPOCH, ALTER_PARTITION, ENVELOPE, BROKER_REGISTRATION,
                 BROKER_HEARTBEAT, ALLOCATE_PRODUCER_IDS -> throw new IllegalArgumentException(header.api().toString());
        };
    }

    /** 옛 버전은 멤버 하나 - 그 멤버의 결과가 응답 전체의 결과 */
    private CompletableFuture<Struct> leaveGroup(int version, Struct body) {
        if (version >= LEAVE_MANY_VERSION) {
            return groups.leave(body);
        }
        return groups.leave(new Struct().set(GROUP_ID, body.string(GROUP_ID))
                .set(MEMBERS, List.of(new Struct().set(MEMBER_ID, body.string(MEMBER_ID))
                        .set(GROUP_INSTANCE_ID, null))))
                .thenApply(response -> new Struct().set(ERROR_CODE, (short) response.firstError()));
    }

    private Struct describeGroups(int version, Struct body) {
        List<Struct> described = groups.describe(version, body.strings(GROUP_IDS));
        if (body.bool(INCLUDE_AUTHORIZED_OPERATIONS)) {
            described.stream().filter(group -> group.int16(ERROR_CODE) == 0)
                    .forEach(group -> group.set(AUTHORIZED_OPERATIONS, GROUP_OPERATIONS));
        }
        return new Struct().set(GROUPS, described);
    }

    /** acks=0 인 Produce - 클라이언트가 응답을 기다리지 않음 */
    public static boolean expectsResponse(RequestHeader header, Struct body) {
        return header.api() != Api.PRODUCE || body.int16(ACKS) != 0;
    }

    /** 트랜잭션 없음 - 중복 방지용 번호만 발급 */
    private CompletableFuture<Struct> initProducerId(Struct body) {
        if (body.string(TRANSACTIONAL_ID) != null) {
            return completedFuture(noProducerId(ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED));
        }
        if (body.int64(PRODUCER_ID) == -1 != (body.int16(PRODUCER_EPOCH) == -1)) {
            return completedFuture(noProducerId(ErrorCode.INVALID_REQUEST));
        }
        // 컨트롤러가 없으면 클라이언트가 다시 물음
        return producerIds.next().handle((id, e) -> e != null ? noProducerId(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
                : new Struct().error(ErrorCode.NONE).set(PRODUCER_ID, id));
    }

    private static Struct noProducerId(ErrorCode error) {
        return new Struct().error(error).set(PRODUCER_EPOCH, (short) -1);
    }

    /** 컨트롤러에게 그대로 전달 - 컨트롤러가 다른 브로커면 응답 직후 이 브로커에는 아직 안 보일 수 있음, Kafka 와 같음 */
    private CompletableFuture<Struct> createTopics(RequestHeader header, Struct body, String clientHost) {
        return requests.forward(header, body, clientHost, CONTROLLER_TIMEOUT)
                .exceptionally(e -> new Struct().set(TOPICS, timedOut(body.structs(TOPICS))));
    }

    private CompletableFuture<Struct> createPartitions(RequestHeader header, Struct body, String clientHost) {
        return requests.forward(header, body, clientHost, CONTROLLER_TIMEOUT)
                .exceptionally(e -> new Struct().set(RESULTS, timedOut(body.structs(TOPICS))));
    }

    private CompletableFuture<Struct> deleteTopics(RequestHeader header, Struct body, String clientHost) {
        return requests.forward(header, body, clientHost, CONTROLLER_TIMEOUT).exceptionally(e -> new Struct()
                .set(RESPONSES, TopicDeletion.requested(body).stream()
                        .map(topic -> topic.only(NAME, TOPIC_ID).error(ErrorCode.REQUEST_TIMED_OUT)).toList()));
    }

    /** 컨트롤러가 제때 답하지 않은 요청의 결과 - 토픽마다 하나 */
    private static List<Struct> timedOut(List<Struct> requested) {
        return requested.stream().map(topic -> topic.only(NAME).error(ErrorCode.REQUEST_TIMED_OUT)
                .set(ERROR_MESSAGE, "The request timed out.")).toList();
    }

    /**
     * 요청받지 않은 토픽 만들기 - 결과를 기다리지 않고, 거절돼도 그대로 (AutoTopicCreationManager)
     *
     * @param name 만들 토픽 - __consumer_offsets 면 파티션과 사본 수는 따로 정한 대로
     */
    private void create(String name) {
        if (!creating.add(name)) {
            return;
        }
        boolean offsets = name.equals(TopicNames.CONSUMER_OFFSETS);
        createTopics(new RequestHeader(Api.CREATE_TOPICS, Api.CREATE_TOPICS.maxVersion(), 0, ""),
                new Struct().set(VALIDATE_ONLY, false).set(TOPICS, List.of(new Struct().set(NAME, name)
                        .set(NUM_PARTITIONS, offsets ? groups.config().offsetsPartitions() : -1)
                        .set(REPLICATION_FACTOR, (short) (offsets ? config.offsetsReplicas() : -1)))), "/127.0.0.1")
                .whenComplete((result, e) -> creating.remove(name));
    }

    private Struct apiVersions(RequestHeader header, Struct body) {
        if (header.unsupportedVersion()) {
            // 자기 범위만 알려 줌 - 클라이언트가 맞는 버전으로 다시 물음 (KIP-511)
            return new Struct().error(ErrorCode.UNSUPPORTED_VERSION).set(API_KEYS, List.of(range(Api.API_VERSIONS)));
        }
        if (header.version() >= 3 && !(SOFTWARE.matcher(body.string(CLIENT_SOFTWARE_NAME)).matches()
                && SOFTWARE.matcher(body.string(CLIENT_SOFTWARE_VERSION)).matches())) {
            return new Struct().error(ErrorCode.INVALID_REQUEST);
        }
        List<Struct> ranges = new ArrayList<>();
        for (Api api : Api.open()) {
            ranges.add(range(api));
        }
        return new Struct().error(ErrorCode.NONE).set(API_KEYS, ranges);
    }

    private static Struct range(Api api) {
        // 실제로는 3부터 - 0 이 없으면 librdkafka 가 쓰기를 포기 (KAFKA-18659)
        int minVersion = api == Api.PRODUCE ? 0 : api.minVersion();
        return new Struct().set(API_KEY, (short) api.key()).set(MIN_VERSION, (short) minVersion)
                .set(MAX_VERSION, (short) api.maxVersion());
    }

    private Struct metadata(int version, Struct body) {
        List<Struct> requested = body.structs(TOPICS);
        // v0 은 null 을 못 보내서 빈 목록이 "전체"
        boolean all = requested == null || version == 0 && requested.isEmpty();
        List<Struct> found = new ArrayList<>();
        if (all) {
            topics.all().forEach(topic -> found.add(describe(topic)));
        } else {
            ErrorCode problem = checkRequested(version, requested);
            if (problem != ErrorCode.NONE) {
                return metadataError(requested, problem);
            }
            lookUp(requested, body.bool(ALLOW_AUTO_TOPIC_CREATION), found);
        }
        if (body.bool(INCLUDE_TOPIC_AUTHORIZED_OPERATIONS)) {
            for (Struct topic : found) {
                if (topic.string(NAME) != null) {
                    topic.set(TOPIC_AUTHORIZED_OPERATIONS, TOPIC_OPERATIONS);
                }
            }
        }
        List<ClusterImage.Member> alive = topics.cluster().members().stream()
                .filter(ClusterImage.Member::alive).toList();
        Struct response = new Struct()
                .set(BROKERS, alive.stream().map(member -> new Struct().set(NODE_ID, member.id())
                        .set(HOST, member.host()).set(PORT, member.port())).toList())
                .set(CLUSTER_ID, config.clusterId())
                // 컨트롤러에게는 브로커가 전달 - 켜진 아무 브로커나 (KRaftMetadataCache.getRandomAliveBrokerId)
                .set(CONTROLLER_ID, alive.isEmpty() ? -1
                        : alive.get(ThreadLocalRandom.current().nextInt(alive.size())).id())
                .set(TOPICS, found);
        if (body.bool(INCLUDE_CLUSTER_AUTHORIZED_OPERATIONS)) {
            response.set(CLUSTER_AUTHORIZED_OPERATIONS, CLUSTER_OPERATIONS);
        }
        return response;
    }

    /** v10·11 은 자리만 있고 쓰지 못하는 버전 - 번호 조회는 v12 부터 */
    private static ErrorCode checkRequested(int version, List<Struct> requested) {
        boolean anyId = requested.stream().anyMatch(topic -> !topic.uuid(TOPIC_ID).equals(Uuids.ZERO));
        boolean anyNull = requested.stream().anyMatch(topic -> topic.string(NAME) == null);
        if (version < 12) {
            return anyId || anyNull ? ErrorCode.INVALID_REQUEST : ErrorCode.NONE;
        }
        // 번호도 이름도 없는 요청 - KafkaApis 처리 중 예외와 같은 코드
        return anyNull && !anyId ? ErrorCode.UNKNOWN_SERVER_ERROR : ErrorCode.NONE;
    }

    private static Struct metadataError(List<Struct> requested, ErrorCode error) {
        List<Struct> results = new ArrayList<>();
        for (Struct topic : requested) {
            String name = topic.string(NAME);
            results.add(new Struct().error(error).set(NAME, name == null ? "" : name)
                    .set(TOPIC_ID, topic.uuid(TOPIC_ID)));
        }
        return new Struct().set(TOPICS, results).error(error);
    }

    private void lookUp(List<Struct> requested, boolean allowCreate, List<Struct> found) {
        Set<UUID> ids = new LinkedHashSet<>();
        requested.forEach(topic -> ids.add(topic.uuid(TOPIC_ID)));
        ids.remove(Uuids.ZERO);
        if (!ids.isEmpty()) {
            // 번호가 하나라도 있으면 이름은 보지 않음
            for (UUID id : ids) {
                found.add(topics.get(id).map(this::describe).orElseGet(() ->
                        new Struct().error(ErrorCode.UNKNOWN_TOPIC_ID).set(NAME, null).set(TOPIC_ID, id)));
            }
            return;
        }
        Set<String> names = new LinkedHashSet<>();
        requested.forEach(topic -> names.add(topic.string(NAME)));
        List<Struct> missing = new ArrayList<>();
        for (String name : names) {
            topics.get(name).ifPresentOrElse(topic -> found.add(describe(topic)),
                    () -> missing.add(missing(name, allowCreate && config.autoCreateTopics())));
        }
        found.addAll(missing);
    }

    /** 자동 생성해도 이번 응답은 "없음" - 클라이언트가 다시 물을 때부터 보임 (AutoTopicCreationManager) */
    private Struct missing(String name, boolean create) {
        ErrorCode error = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
        if (TopicNames.problem(name).isPresent()) {
            error = ErrorCode.INVALID_TOPIC_EXCEPTION;
        } else if (create) {
            create(name);
        }
        return new Struct().error(error).set(NAME, name).set(IS_INTERNAL, TopicNames.internal(name));
    }

    private Struct describe(Topic topic) {
        ClusterImage cluster = topics.cluster();
        List<Struct> partitions = new ArrayList<>();
        for (Topic.Partition partition : topic.partitions()) {
            boolean led = cluster.alive(partition.leader());
            partitions.add(new Struct().error(led ? ErrorCode.NONE : ErrorCode.LEADER_NOT_AVAILABLE)
                    .set(PARTITION_INDEX, partition.index())
                    .set(LEADER_ID, led ? partition.leader() : ClusterImage.NO_LEADER)
                    .set(LEADER_EPOCH, partition.leaderEpoch())
                    .set(REPLICA_NODES, partition.replicas())
                    .set(ISR_NODES, partition.isr())
                    .set(OFFLINE_REPLICAS, partition.replicas().stream().filter(id -> !cluster.alive(id)).toList()));
        }
        return new Struct().error(ErrorCode.NONE).set(NAME, topic.name()).set(TOPIC_ID, topic.id())
                .set(IS_INTERNAL, TopicNames.internal(topic.name())).set(PARTITIONS, partitions);
    }

    private static int bits(int... positions) {
        int bits = 0;
        for (int position : positions) {
            bits |= 1 << position;
        }
        return bits;
    }
}
