package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;
import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.TopicNames;
import aquakafka.group.GroupCoordinator;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.FieldName;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** 그룹 요청 중 토픽도 함께 봐야 하는 것 - 맡은 브로커 찾기와 오프셋 (KafkaApis) */
final class GroupHandler {

    /** 무엇을 맡은 브로커를 찾는지 (CoordinatorType) */
    private static final int GROUP_KEY = 0;
    private static final int TRANSACTION_KEY = 1;
    private static final int SHARE_KEY = 2;
    /** 여러 이름을 한 번에 묻는 첫 버전 */
    private static final int MANY_KEYS_VERSION = 4;
    /** 토픽을 이름 대신 번호로 가리키는 첫 버전 */
    private static final int TOPIC_ID_VERSION = 10;
    /** 그룹을 여러 개 묻는 첫 버전 */
    private static final int MANY_GROUPS_VERSION = 8;
    /** 그룹 전체의 오류를 따로 적는 첫 버전 */
    private static final int GROUP_ERROR_VERSION = 2;

    /** @param id 맡은 브로커 - 오류면 -1 */
    private record Located(ErrorCode error, int id, String host, int port) {

        static Located refused(ErrorCode error) {
            return new Located(error, -1, "", -1);
        }

        static Located at(ClusterImage.Member broker) {
            return new Located(ErrorCode.NONE, broker.id(), broker.host(), broker.port());
        }

        Struct answer() {
            return new Struct().error(error).set(NODE_ID, id).set(HOST, host).set(PORT, port);
        }
    }

    private final Topics topics;
    private final GroupCoordinator groups;
    private final Consumer<String> create;

    /** @param create 없는 토픽을 만들어 달라고 부탁할 곳 */
    GroupHandler(Topics topics, GroupCoordinator groups, Consumer<String> create) {
        this.topics = topics;
        this.groups = groups;
        this.create = create;
    }

    Struct findCoordinator(int version, Struct body) {
        int type = body.int8(KEY_TYPE);
        if (version < MANY_KEYS_VERSION) {
            Located found = locate(type, body.string(KEY));
            return found.answer().set(ERROR_MESSAGE, message(found.error));
        }
        boolean known = type >= GROUP_KEY && type <= SHARE_KEY;
        return new Struct().set(COORDINATORS, body.strings(COORDINATOR_KEYS).stream().map(key -> {
            Located found = locate(type, key);
            return found.answer().set(KEY, key).set(ERROR_MESSAGE, known ? "" : message(found.error));
        }).toList());
    }

    /** 그룹 이름으로 고른 __consumer_offsets 파티션의 리더 */
    private Located locate(int type, String key) {
        if (type == TRANSACTION_KEY) {
            // 트랜잭션 없음 - 번호 발급(InitProducerId)과 같은 거절, 클라이언트가 계속 다시 묻지 않게
            return Located.refused(ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
        }
        if (type != GROUP_KEY) {
            return Located.refused(ErrorCode.INVALID_REQUEST);
        }
        Optional<Topic> offsets = topics.get(TopicNames.CONSUMER_OFFSETS);
        if (offsets.isEmpty()) {
            // 자동 생성을 껐어도 - 이번 응답은 "아직", 다시 물을 때부터 있음
            create.accept(TopicNames.CONSUMER_OFFSETS);
            return Located.refused(ErrorCode.COORDINATOR_NOT_AVAILABLE);
        }
        List<Topic.Partition> partitions = offsets.get().partitions();
        int leader = partitions.get(GroupCoordinator.partitionOf(key, partitions.size())).leader();
        return topics.cluster().member(leader).filter(ClusterImage.Member::alive).map(Located::at)
                .orElseGet(() -> Located.refused(ErrorCode.COORDINATOR_NOT_AVAILABLE));
    }

    /** 문구까지 답하는 경우만 (Errors.message) */
    private static String message(ErrorCode error) {
        return switch (error) {
            case NONE -> "NONE";
            case COORDINATOR_NOT_AVAILABLE -> "The coordinator is not available.";
            case TRANSACTIONAL_ID_AUTHORIZATION_FAILED -> "Transactional Id authorization failed.";
            default -> "This most likely occurs because of a request being malformed by the client library or the"
                    + " message was sent to an incompatible broker. See the broker logs for more details.";
        };
    }

    CompletableFuture<Struct> commit(int version, Struct body) {
        Results results = new Results(version >= TOPIC_ID_VERSION);
        List<Struct> valid = existing(body.structs(TOPICS), version >= TOPIC_ID_VERSION, results);
        if (valid.isEmpty()) {
            return completedFuture(new Struct().set(TOPICS, results.topics()));
        }
        return groups.commit(version, new Struct().set(GROUP_ID, body.string(GROUP_ID))
                .set(GENERATION_ID_OR_MEMBER_EPOCH, body.int32(GENERATION_ID_OR_MEMBER_EPOCH))
                .set(MEMBER_ID, body.string(MEMBER_ID)).set(GROUP_INSTANCE_ID, body.string(GROUP_INSTANCE_ID))
                .set(RETENTION_TIME_MS, body.int64(RETENTION_TIME_MS)).set(TOPICS, valid)).thenApply(committed -> {
            results.addAll(committed);
            return new Struct().set(TOPICS, results.topics());
        });
    }

    CompletableFuture<Struct> delete(Struct body) {
        Results results = new Results(false);
        List<Struct> valid = existing(body.structs(TOPICS), false, results);
        return groups.deleteOffsets(body.string(GROUP_ID), valid).thenApply(response -> {
            if (response.int16(ERROR_CODE) != 0) {
                return response;
            }
            results.addAll(response.structs(TOPICS));
            return response.set(TOPICS, results.topics());
        });
    }

    /**
     * 있는 토픽과 파티션만 - 저장에 필요한 이름과 번호를 모두 채움
     *
     * @param byId    요청이 토픽을 번호로 가리킴
     * @param results 없는 것의 오류를 담을 곳
     */
    private List<Struct> existing(List<Struct> requested, boolean byId, Results results) {
        List<Struct> valid = new ArrayList<>();
        for (Struct request : requested) {
            Optional<Topic> topic = byId ? topics.get(request.uuid(TOPIC_ID)) : topics.get(request.string(NAME));
            List<Struct> partitions = new ArrayList<>();
            for (Struct partition : request.structs(PARTITIONS)) {
                int index = partition.int32(PARTITION_INDEX);
                if (topic.flatMap(found -> found.partition(index)).isPresent()) {
                    partitions.add(partition);
                } else {
                    results.add(request, new Struct().set(PARTITION_INDEX, index)
                            .error(topic.isEmpty() && byId ? ErrorCode.UNKNOWN_TOPIC_ID
                                    : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
                }
            }
            if (!partitions.isEmpty()) {
                valid.add(new Struct().set(NAME, topic.get().name()).set(TOPIC_ID, topic.get().id())
                        .set(PARTITIONS, partitions));
            }
        }
        return valid;
    }

    /** 토픽별 결과 - 오류가 있던 토픽이 먼저, 같은 토픽의 파티션은 한데 (OffsetCommitResponse.Builder) */
    private static final class Results {

        private final FieldName<?> key;
        private final Map<Object, Struct> failed = new LinkedHashMap<>();
        private List<Struct> succeeded = List.of();

        private Results(boolean byId) {
            key = byId ? TOPIC_ID : NAME;
        }

        private void add(Struct topic, Struct partition) {
            failed.computeIfAbsent(topic.only(key), same -> topic.only(key).set(PARTITIONS, new ArrayList<>()))
                    .structs(PARTITIONS).add(partition);
        }

        private void addAll(List<Struct> results) {
            succeeded = results;
        }

        private List<Struct> topics() {
            if (failed.isEmpty()) {
                return succeeded;
            }
            for (Struct topic : succeeded) {
                Struct same = failed.putIfAbsent(topic.only(key), topic);
                if (same != null) {
                    List<Struct> partitions = new ArrayList<>(same.structs(PARTITIONS));
                    partitions.addAll(topic.structs(PARTITIONS));
                    same.set(PARTITIONS, partitions);
                }
            }
            return List.copyOf(failed.values());
        }
    }

    CompletableFuture<Struct> fetch(int version, Struct body) {
        if (version >= MANY_GROUPS_VERSION) {
            return GroupCoordinator.all(body.structs(GROUPS).stream()
                    .map(group -> fetch(version, group.string(GROUP_ID), group.structs(TOPICS))
                            .thenApply(found -> found.set(GROUP_ID, group.string(GROUP_ID)))).toList())
                    .thenApply(found -> new Struct().set(GROUPS, found));
        }
        return fetch(version, body.string(GROUP_ID), body.structs(TOPICS));
    }

    /** @param asked null 이면 커밋한 것 전부 */
    private CompletableFuture<Struct> fetch(int version, String groupId, List<Struct> asked) {
        boolean byId = version >= TOPIC_ID_VERSION;
        List<Struct> unknown = new ArrayList<>();
        List<Struct> known = byId && asked != null ? named(asked, unknown) : asked;
        return groups.fetch(groupId, known).thenApply(response -> found(version, asked, unknown, response));
    }

    /** @param unknown 번호를 모르는 토픽의 결과를 담을 곳 */
    private List<Struct> named(List<Struct> asked, List<Struct> unknown) {
        List<Struct> known = new ArrayList<>();
        for (Struct topic : asked) {
            topics.nameOf(topic.uuid(TOPIC_ID)).ifPresentOrElse(name -> known.add(new Struct().set(NAME, name)
                            .set(TOPIC_ID, topic.uuid(TOPIC_ID))
                            .set(PARTITION_INDEXES, topic.int32s(PARTITION_INDEXES))),
                    () -> unknown.add(failed(topic, ErrorCode.UNKNOWN_TOPIC_ID)));
        }
        return known;
    }

    /** @param unknown 번호를 모르는 토픽의 결과 */
    private Struct found(int version, List<Struct> asked, List<Struct> unknown, Struct response) {
        boolean byId = version >= TOPIC_ID_VERSION;
        int error = response.int16(ERROR_CODE);
        if (error != 0) {
            return version >= GROUP_ERROR_VERSION ? response : new Struct().set(TOPICS,
                    asked.stream().map(topic -> failed(topic, ErrorCode.of(error))).toList());
        }
        List<Struct> found = new ArrayList<>(response.structs(TOPICS));
        if (byId && asked == null) {
            found.forEach(topic -> topic.set(TOPIC_ID, idOf(topic.string(NAME))));
            // 번호로만 답하는 버전 - 지워진 토픽은 가리킬 방법이 없음
            found.removeIf(topic -> topic.uuid(TOPIC_ID).equals(Uuids.ZERO));
        }
        found.addAll(unknown);
        return response.set(TOPICS, found);
    }

    private UUID idOf(String name) {
        return topics.get(name).map(Topic::id).orElse(Uuids.ZERO);
    }

    private static Struct failed(Struct topic, ErrorCode error) {
        return topic.only(NAME, TOPIC_ID).set(PARTITIONS, topic.int32s(PARTITION_INDEXES).stream()
                .map(partition -> new Struct().error(error).set(PARTITION_INDEX, partition)
                        .set(COMMITTED_OFFSET, -1L).set(OFFSET_METADATA, "")).toList());
    }
}
