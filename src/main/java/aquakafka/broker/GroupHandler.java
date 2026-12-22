package aquakafka.broker;

import aquakafka.group.GroupCoordinator;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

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

    private final Broker.Config config;
    private final Topics topics;
    private final GroupCoordinator groups;

    GroupHandler(Broker.Config config, Topics topics, GroupCoordinator groups) {
        this.config = config;
        this.topics = topics;
        this.groups = groups;
    }

    Struct findCoordinator(int version, Struct body) {
        int type = body.int8("KeyType");
        ErrorCode error = locate(type);
        if (version < MANY_KEYS_VERSION) {
            return coordinator(error).set("ErrorMessage", message(error));
        }
        boolean known = type >= GROUP_KEY && type <= SHARE_KEY;
        return new Struct().set("Coordinators", body.strings("CoordinatorKeys").stream()
                .map(key -> coordinator(error).set("Key", key).set("ErrorMessage", known ? "" : message(error)))
                .toList());
    }

    /** 브로커가 한 대라 맡는 곳은 늘 여기 - __consumer_offsets 가 있어야 맡을 수 있음 */
    private ErrorCode locate(int type) {
        if (type == TRANSACTION_KEY) {
            // 트랜잭션 없음 - 번호 발급(InitProducerId)과 같은 거절, 클라이언트가 계속 다시 묻지 않게
            return ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
        }
        if (type != GROUP_KEY) {
            return ErrorCode.INVALID_REQUEST;
        }
        if (topics.contains(TopicNames.CONSUMER_OFFSETS)) {
            return ErrorCode.NONE;
        }
        try {
            // 자동 생성을 껐어도 - 이번 응답은 "아직", 다시 물을 때부터 있음
            topics.create(TopicNames.CONSUMER_OFFSETS, groups.config().offsetsPartitions());
        } catch (Topic.Rejected ignored) {
            // 그 사이에 다른 요청이 만듦, 또는 비슷한 이름과 겹침
        }
        return ErrorCode.COORDINATOR_NOT_AVAILABLE;
    }

    private Struct coordinator(ErrorCode error) {
        boolean found = error == ErrorCode.NONE;
        return new Struct().error(error).set("NodeId", found ? config.nodeId() : -1)
                .set("Host", found ? config.host() : "").set("Port", found ? config.port() : -1);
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

    Struct commit(int version, Struct body) {
        Results results = new Results(version >= TOPIC_ID_VERSION);
        List<Struct> valid = existing(body.structs("Topics"), version >= TOPIC_ID_VERSION, results);
        if (!valid.isEmpty()) {
            results.addAll(groups.commit(version, new Struct().set("GroupId", body.string("GroupId"))
                    .set("GenerationIdOrMemberEpoch", body.int32("GenerationIdOrMemberEpoch"))
                    .set("MemberId", body.string("MemberId")).set("GroupInstanceId", body.string("GroupInstanceId"))
                    .set("RetentionTimeMs", body.int64("RetentionTimeMs")).set("Topics", valid)));
        }
        return new Struct().set("Topics", results.topics());
    }

    Struct delete(Struct body) {
        Results results = new Results(false);
        List<Struct> valid = existing(body.structs("Topics"), false, results);
        Struct response = groups.deleteOffsets(body.string("GroupId"), valid);
        if (response.int16("ErrorCode") != 0) {
            return response;
        }
        results.addAll(response.structs("Topics"));
        return response.set("Topics", results.topics());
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
            Topic topic = byId ? topics.get(request.uuid("TopicId")) : topics.get(request.string("Name"));
            List<Struct> partitions = new ArrayList<>();
            for (Struct partition : request.structs("Partitions")) {
                int index = partition.int32("PartitionIndex");
                if (topic != null && topic.partition(index) != null) {
                    partitions.add(partition);
                } else {
                    results.add(request, new Struct().set("PartitionIndex", index)
                            .error(topic == null && byId ? ErrorCode.UNKNOWN_TOPIC_ID
                                    : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
                }
            }
            if (!partitions.isEmpty()) {
                valid.add(new Struct().set("Name", topic.name()).set("TopicId", topic.id())
                        .set("Partitions", partitions));
            }
        }
        return valid;
    }

    /** 토픽별 결과 - 오류가 있던 토픽이 먼저, 같은 토픽의 파티션은 한데 (OffsetCommitResponse.Builder) */
    private static final class Results {

        private final String key;
        private final Map<Object, Struct> failed = new LinkedHashMap<>();
        private List<Struct> succeeded = List.of();

        private Results(boolean byId) {
            key = byId ? "TopicId" : "Name";
        }

        private void add(Struct topic, Struct partition) {
            failed.computeIfAbsent(topic.only(key), same -> topic.only(key).set("Partitions", new ArrayList<>()))
                    .structs("Partitions").add(partition);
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
                    List<Struct> partitions = new ArrayList<>(same.structs("Partitions"));
                    partitions.addAll(topic.structs("Partitions"));
                    same.set("Partitions", partitions);
                }
            }
            return List.copyOf(failed.values());
        }
    }

    Struct fetch(int version, Struct body) {
        if (version >= MANY_GROUPS_VERSION) {
            return new Struct().set("Groups", body.structs("Groups").stream()
                    .map(group -> fetch(version, group.string("GroupId"), group.structs("Topics"))
                            .set("GroupId", group.string("GroupId"))).toList());
        }
        return fetch(version, body.string("GroupId"), body.structs("Topics"));
    }

    /** @param asked null 이면 커밋한 것 전부 */
    private Struct fetch(int version, String groupId, List<Struct> asked) {
        boolean byId = version >= TOPIC_ID_VERSION;
        List<Struct> known = asked;
        List<Struct> unknown = new ArrayList<>();
        if (byId && asked != null) {
            known = new ArrayList<>();
            for (Struct topic : asked) {
                String name = topics.nameOf(topic.uuid("TopicId"));
                if (name == null) {
                    unknown.add(failed(topic, ErrorCode.UNKNOWN_TOPIC_ID));
                } else {
                    known.add(new Struct().set("Name", name).set("TopicId", topic.uuid("TopicId"))
                            .set("PartitionIndexes", topic.int32s("PartitionIndexes")));
                }
            }
        }
        Struct response = groups.fetch(groupId, known);
        int error = response.int16("ErrorCode");
        if (error != 0) {
            return version >= GROUP_ERROR_VERSION ? response : new Struct().set("Topics",
                    asked.stream().map(topic -> failed(topic, ErrorCode.of(error))).toList());
        }
        List<Struct> found = new ArrayList<>(response.structs("Topics"));
        if (byId && asked == null) {
            found.forEach(topic -> topic.set("TopicId", idOf(topic.string("Name"))));
            // 번호로만 답하는 버전 - 지워진 토픽은 가리킬 방법이 없음
            found.removeIf(topic -> topic.uuid("TopicId").equals(Uuids.ZERO));
        }
        found.addAll(unknown);
        return response.set("Topics", found);
    }

    private UUID idOf(String name) {
        Topic topic = topics.get(name);
        return topic == null ? Uuids.ZERO : topic.id();
    }

    private static Struct failed(Struct topic, ErrorCode error) {
        return topic.only("Name", "TopicId").set("Partitions", topic.int32s("PartitionIndexes").stream()
                .map(partition -> new Struct().error(error).set("PartitionIndex", partition)
                        .set("CommittedOffset", -1L).set("Metadata", "")).toList());
    }
}
