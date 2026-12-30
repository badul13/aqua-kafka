package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ConfigResource;
import aquakafka.cluster.TopicConfig;
import aquakafka.cluster.TopicNames;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** 토픽에 적용된 설정과 그 값을 정한 곳 (ConfigHelper) - 토픽 말고 다른 대상의 설정은 없음 */
final class DescribeConfigsHandler {

    private static final String MALFORMED = "This most likely occurs because of a request being malformed by the"
            + " client library or the message was sent to an incompatible broker. See the broker logs for more details.";

    private final Topics topics;
    /** 브로커에 직접 정한 값 */
    private final Map<String, String> given;

    DescribeConfigsHandler(Topics topics, Map<String, String> given) {
        this.topics = topics;
        this.given = given;
    }

    Struct handle(Struct body) {
        List<Struct> resources = body.structs(RESOURCES);
        // 모르는 종류가 하나라도 있으면 전부 거절
        boolean malformed = resources.stream().anyMatch(asked -> ConfigResource.of(asked).isEmpty());
        return new Struct().set(RESULTS, resources.stream()
                .map(asked -> (malformed ? refuse(ErrorCode.INVALID_REQUEST, MALFORMED) : describe(asked, body))
                        .set(RESOURCE_TYPE, (byte) asked.int8(RESOURCE_TYPE))
                        .set(RESOURCE_NAME, asked.string(RESOURCE_NAME))).toList());
    }

    private Struct describe(Struct asked, Struct body) {
        ConfigResource type = ConfigResource.of(asked).orElseThrow();
        if (type != ConfigResource.TOPIC) {
            return refuse(ErrorCode.INVALID_REQUEST, "Unsupported resource type: " + type);
        }
        String name = asked.string(RESOURCE_NAME);
        Optional<String> problem = TopicNames.problem(name);
        if (problem.isPresent()) {
            return refuse(ErrorCode.INVALID_TOPIC_EXCEPTION, problem.get());
        }
        return topics.get(name).map(topic -> new Struct().error(ErrorCode.NONE)
                        .set(CONFIGS, configs(topic, asked.strings(CONFIGURATION_KEYS), body)))
                .orElseGet(() -> new Struct().error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
    }

    private static Struct refuse(ErrorCode error, String message) {
        return new Struct().error(error).set(ERROR_MESSAGE, message);
    }

    /** @param keys 물어본 설정 - null 이거나 비어 있으면 전부, 모르는 이름은 무시 */
    private List<Struct> configs(Topic topic, List<String> keys, Struct body) {
        Map<String, String> own = topics.configs(topic);
        return Arrays.stream(TopicConfig.values())
                .filter(config -> keys == null || keys.isEmpty() || keys.contains(config.key()))
                .map(config -> describe(config.apply(own, given), body)).toList();
    }

    private static Struct describe(TopicConfig.Applied applied, Struct body) {
        TopicConfig config = applied.config();
        Struct described = new Struct().set(NAME, config.key()).set(VALUE, applied.value())
                .set(CONFIG_SOURCE, applied.source().code()).set(CONFIG_TYPE, config.type().code())
                .set(DOCUMENTATION, body.bool(INCLUDE_DOCUMENTATION) ? config.documentation() : null);
        if (body.bool(INCLUDE_SYNONYMS)) {
            described.set(SYNONYMS, applied.origins().stream().map(origin -> new Struct().set(NAME, origin.name())
                    .set(VALUE, origin.value()).set(SOURCE, origin.source().code())).toList());
        }
        return described;
    }
}
