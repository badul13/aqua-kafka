package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

/** DeleteTopics 요청 하나의 검사 - 이름이나 번호로 가리킨 토픽마다 따로 성공하거나 거절 (ControllerApis.deleteTopics) */
public final class TopicDeletion {

    private final ClusterImage image;
    private final List<Struct> results = new ArrayList<>();
    /** 지울 토픽 */
    private final Map<UUID, String> found = new LinkedHashMap<>();

    TopicDeletion(ClusterImage image) {
        this.image = image;
    }

    /** 요청한 토픽마다 이름과 번호 - 이름만 보내던 옛 버전도 같은 모양으로 */
    public static List<Struct> requested(Struct request) {
        return Stream.concat(request.structs(TOPICS).stream(), request.strings(TOPIC_NAMES).stream()
                .map(name -> new Struct().set(NAME, name).set(TOPIC_ID, Uuids.ZERO))).toList();
    }

    Plan plan(Struct request) {
        List<String> names = new ArrayList<>();
        List<UUID> ids = new ArrayList<>();
        for (Struct asked : requested(request)) {
            String name = asked.string(NAME);
            UUID id = asked.uuid(TOPIC_ID);
            boolean numbered = !id.equals(Uuids.ZERO);
            if (name != null && numbered) {
                refuse(name, id, ErrorCode.INVALID_REQUEST, "You may not specify both topic name and topic id.");
            } else if (name != null) {
                names.add(name);
            } else if (numbered) {
                ids.add(id);
            } else {
                refuse(null, id, ErrorCode.INVALID_REQUEST, "Neither topic name nor id were specified.");
            }
        }
        findIds(ids);
        findNames(names);
        found.forEach((id, name) -> results.add(result(name, id, ErrorCode.NONE, null)));
        return new Plan(new Struct().set(RESPONSES, results), found.keySet().stream()
                .map(id -> MetadataRecords.Kind.REMOVE_TOPIC.record(new Struct().set(TOPIC_ID, id))).toList());
    }

    private void findIds(List<UUID> ids) {
        Set<UUID> repeated = Plan.repeated(ids);
        repeated.forEach(id -> refuse(null, id, ErrorCode.INVALID_REQUEST, "Duplicate topic id."));
        for (UUID id : ids) {
            if (repeated.contains(id)) {
                continue;
            }
            Optional<ClusterImage.TopicInfo> topic = image.topic(id);
            if (topic.isPresent()) {
                found.put(id, topic.get().name());
            } else {
                refuse(null, id, ErrorCode.UNKNOWN_TOPIC_ID, "This server does not host this topic ID.");
            }
        }
    }

    /** 번호로도 가리킨 토픽은 지우지 않음 */
    private void findNames(List<String> names) {
        Set<String> repeated = Plan.repeated(names);
        repeated.forEach(name -> refuse(name, Uuids.ZERO, ErrorCode.INVALID_REQUEST, "Duplicate topic name."));
        for (String name : names) {
            if (repeated.contains(name)) {
                continue;
            }
            Optional<UUID> id = image.topic(name).map(ClusterImage.TopicInfo::id);
            if (id.isEmpty()) {
                refuse(name, Uuids.ZERO, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                        "This server does not host this topic-partition.");
            } else if (found.remove(id.get()) != null) {
                refuse(name, id.get(), ErrorCode.INVALID_REQUEST,
                        "The provided topic name maps to an ID that was already supplied.");
            } else {
                found.put(id.get(), name);
            }
        }
    }

    private void refuse(String name, UUID id, ErrorCode error, String message) {
        results.add(result(name, id, error, message));
    }

    private static Struct result(String name, UUID id, ErrorCode error, String message) {
        return new Struct().set(NAME, name).set(TOPIC_ID, id).error(error).set(ERROR_MESSAGE, message);
    }
}
