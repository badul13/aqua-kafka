package aquakafka.protocol;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.arrayOf;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Type.BOOL;
import static aquakafka.protocol.Type.INT16;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.INT64;
import static aquakafka.protocol.Type.INT8;
import static aquakafka.protocol.Type.STRING;
import static aquakafka.protocol.Type.UUID;

/**
 * 처리하는 요청 종류 - ApiVersions 응답으로 알리는 목록
 * 필드 이름·버전·태그는 Kafka 4.3.0 의 clients/src/main/resources/common/message 정의 그대로
 */
public enum Api {

    METADATA(3, "Metadata", 0, 13,
            Schema.of("MetadataRequest", "9+",
                    array("Topics", "0+",
                            field("TopicId", UUID, "10+"),
                            field("Name", STRING, "0+").nullable("10+")).nullable("1+"),
                    field("AllowAutoTopicCreation", BOOL, "4+").fallback(true),
                    field("IncludeClusterAuthorizedOperations", BOOL, "8-10"),
                    field("IncludeTopicAuthorizedOperations", BOOL, "8+")),
            Schema.of("MetadataResponse", "9+",
                    field("ThrottleTimeMs", INT32, "3+"),
                    array("Brokers", "0+",
                            field("NodeId", INT32, "0+"),
                            field("Host", STRING, "0+"),
                            field("Port", INT32, "0+"),
                            field("Rack", STRING, "1+").nullable("1+").fallback(null)),
                    field("ClusterId", STRING, "2+").nullable("2+").fallback(null),
                    field("ControllerId", INT32, "1+").fallback(-1),
                    array("Topics", "0+",
                            field("ErrorCode", INT16, "0+"),
                            field("Name", STRING, "0+").nullable("12+"),
                            field("TopicId", UUID, "10+"),
                            field("IsInternal", BOOL, "1+"),
                            array("Partitions", "0+",
                                    field("ErrorCode", INT16, "0+"),
                                    field("PartitionIndex", INT32, "0+"),
                                    field("LeaderId", INT32, "0+"),
                                    field("LeaderEpoch", INT32, "7+").fallback(-1),
                                    arrayOf("ReplicaNodes", INT32, "0+"),
                                    arrayOf("IsrNodes", INT32, "0+"),
                                    arrayOf("OfflineReplicas", INT32, "5+")),
                            field("TopicAuthorizedOperations", INT32, "8+").fallback(Integer.MIN_VALUE)),
                    field("ClusterAuthorizedOperations", INT32, "8-10").fallback(Integer.MIN_VALUE),
                    field("ErrorCode", INT16, "13+"))),

    API_VERSIONS(18, "ApiVersions", 0, 4,
            Schema.of("ApiVersionsRequest", "3+",
                    field("ClientSoftwareName", STRING, "3+"),
                    field("ClientSoftwareVersion", STRING, "3+")),
            Schema.of("ApiVersionsResponse", "3+",
                    field("ErrorCode", INT16, "0+"),
                    array("ApiKeys", "0+",
                            field("ApiKey", INT16, "0+"),
                            field("MinVersion", INT16, "0+"),
                            field("MaxVersion", INT16, "0+")),
                    field("ThrottleTimeMs", INT32, "1+"),
                    array("SupportedFeatures", "3+",
                            field("Name", STRING, "3+"),
                            field("MinVersion", INT16, "3+"),
                            field("MaxVersion", INT16, "3+")).tagged(0),
                    field("FinalizedFeaturesEpoch", INT64, "3+").fallback(-1L).tagged(1),
                    array("FinalizedFeatures", "3+",
                            field("Name", STRING, "3+"),
                            field("MaxVersionLevel", INT16, "3+"),
                            field("MinVersionLevel", INT16, "3+")).tagged(2),
                    field("ZkMigrationReady", BOOL, "3+").tagged(3))),

    CREATE_TOPICS(19, "CreateTopics", 2, 7,
            Schema.of("CreateTopicsRequest", "5+",
                    array("Topics", "0+",
                            field("Name", STRING, "0+"),
                            field("NumPartitions", INT32, "0+"),
                            field("ReplicationFactor", INT16, "0+"),
                            array("Assignments", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    arrayOf("BrokerIds", INT32, "0+")),
                            array("Configs", "0+",
                                    field("Name", STRING, "0+"),
                                    field("Value", STRING, "0+").nullable("0+"))),
                    field("TimeoutMs", INT32, "0+").fallback(60_000),
                    field("ValidateOnly", BOOL, "1+")),
            Schema.of("CreateTopicsResponse", "5+",
                    field("ThrottleTimeMs", INT32, "2+"),
                    array("Topics", "0+",
                            field("Name", STRING, "0+"),
                            field("TopicId", UUID, "7+"),
                            field("ErrorCode", INT16, "0+"),
                            field("ErrorMessage", STRING, "1+").nullable("0+"),
                            field("TopicConfigErrorCode", INT16, "5+").tagged(0),
                            field("NumPartitions", INT32, "5+").fallback(-1),
                            field("ReplicationFactor", INT16, "5+").fallback((short) -1),
                            array("Configs", "5+",
                                    field("Name", STRING, "5+"),
                                    field("Value", STRING, "5+").nullable("5+"),
                                    field("ReadOnly", BOOL, "5+"),
                                    field("ConfigSource", INT8, "5+").fallback((byte) -1),
                                    field("IsSensitive", BOOL, "5+")).nullable("5+"))));

    static final Schema REQUEST_HEADER = Schema.of("RequestHeader", "2+",
            field("RequestApiKey", INT16, "0+"),
            field("RequestApiVersion", INT16, "0+"),
            field("CorrelationId", INT32, "0+"),
            field("ClientId", STRING, "1+").nullable("1+").keepClassic());

    static final Schema RESPONSE_HEADER = Schema.of("ResponseHeader", "1+",
            field("CorrelationId", INT32, "0+"));

    private final int key;
    private final String label;
    private final int minVersion;
    private final int maxVersion;
    private final Schema request;
    private final Schema response;

    Api(int key, String label, int minVersion, int maxVersion, Schema request, Schema response) {
        this.key = key;
        this.label = label;
        this.minVersion = minVersion;
        this.maxVersion = maxVersion;
        this.request = request;
        this.response = response;
    }

    public int key() {
        return key;
    }

    public String label() {
        return label;
    }

    public int minVersion() {
        return minVersion;
    }

    public int maxVersion() {
        return maxVersion;
    }

    public Schema request() {
        return request;
    }

    public Schema response() {
        return response;
    }

    public boolean supports(int version) {
        return version >= minVersion && version <= maxVersion;
    }

    int requestHeaderVersion(int version) {
        return request.flexible().contains(version) ? 2 : 1;
    }

    /** ApiVersions 는 늘 0 - 서로 버전을 모르는 상태에서 첫 응답을 읽을 수 있게 (KIP-511) */
    int responseHeaderVersion(int version) {
        return this != API_VERSIONS && response.flexible().contains(version) ? 1 : 0;
    }

    /** 처리하지 않는 번호면 null */
    public static Api of(int key) {
        for (Api api : values()) {
            if (api.key == key) {
                return api;
            }
        }
        return null;
    }
}
