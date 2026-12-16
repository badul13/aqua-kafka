package aquakafka.protocol;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.arrayOf;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Field.struct;
import static aquakafka.protocol.Type.BOOL;
import static aquakafka.protocol.Type.INT16;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.INT64;
import static aquakafka.protocol.Type.INT8;
import static aquakafka.protocol.Type.RECORDS;
import static aquakafka.protocol.Type.STRING;
import static aquakafka.protocol.Type.UUID;

/**
 * 처리하는 요청 종류 - ApiVersions 응답으로 알리는 목록
 * 필드 이름·버전·태그는 Kafka 4.3.0 의 clients/src/main/resources/common/message 정의 그대로
 */
public enum Api {

    PRODUCE(0, "Produce", 3, 13,
            Schema.of("ProduceRequest", "9+",
                    field("TransactionalId", STRING, "3+").nullable("3+").fallback(null),
                    field("Acks", INT16, "0+"),
                    field("TimeoutMs", INT32, "0+"),
                    array("TopicData", "0+",
                            field("Name", STRING, "0-12"),
                            field("TopicId", UUID, "13+"),
                            array("PartitionData", "0+",
                                    field("Index", INT32, "0+"),
                                    field("Records", RECORDS, "0+").nullable("0+")))),
            Schema.of("ProduceResponse", "9+",
                    array("Responses", "0+",
                            field("Name", STRING, "0-12"),
                            field("TopicId", UUID, "13+"),
                            array("PartitionResponses", "0+",
                                    field("Index", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"),
                                    field("BaseOffset", INT64, "0+"),
                                    field("LogAppendTimeMs", INT64, "2+").fallback(-1L),
                                    field("LogStartOffset", INT64, "5+").fallback(-1L),
                                    array("RecordErrors", "8+",
                                            field("BatchIndex", INT32, "8+"),
                                            field("BatchIndexErrorMessage", STRING, "8+").nullable("8+")
                                                    .fallback(null)),
                                    field("ErrorMessage", STRING, "8+").nullable("8+").fallback(null),
                                    struct("CurrentLeader", "10+",
                                            field("LeaderId", INT32, "10+").fallback(-1),
                                            field("LeaderEpoch", INT32, "10+").fallback(-1)).tagged(0))),
                    field("ThrottleTimeMs", INT32, "1+"),
                    array("NodeEndpoints", "10+",
                            field("NodeId", INT32, "10+"),
                            field("Host", STRING, "10+"),
                            field("Port", INT32, "10+"),
                            field("Rack", STRING, "10+").nullable("10+").fallback(null)).tagged(0))),

    FETCH(1, "Fetch", 4, 18,
            Schema.of("FetchRequest", "12+",
                    field("ClusterId", STRING, "12+").nullable("12+").fallback(null).tagged(0),
                    field("ReplicaId", INT32, "0-14").fallback(-1),
                    struct("ReplicaState", "15+",
                            field("ReplicaId", INT32, "15+").fallback(-1),
                            field("ReplicaEpoch", INT64, "15+").fallback(-1L)).tagged(1),
                    field("MaxWaitMs", INT32, "0+"),
                    field("MinBytes", INT32, "0+"),
                    field("MaxBytes", INT32, "3+").fallback(Integer.MAX_VALUE),
                    field("IsolationLevel", INT8, "4+"),
                    field("SessionId", INT32, "7+"),
                    field("SessionEpoch", INT32, "7+").fallback(-1),
                    array("Topics", "0+",
                            field("Topic", STRING, "0-12"),
                            field("TopicId", UUID, "13+"),
                            array("Partitions", "0+",
                                    field("Partition", INT32, "0+"),
                                    field("CurrentLeaderEpoch", INT32, "9+").fallback(-1),
                                    field("FetchOffset", INT64, "0+"),
                                    field("LastFetchedEpoch", INT32, "12+").fallback(-1),
                                    field("LogStartOffset", INT64, "5+").fallback(-1L),
                                    field("PartitionMaxBytes", INT32, "0+"),
                                    field("ReplicaDirectoryId", UUID, "17+").tagged(0),
                                    field("HighWatermark", INT64, "18+").fallback(Long.MAX_VALUE).tagged(1))),
                    array("ForgottenTopicsData", "7+",
                            field("Topic", STRING, "7-12"),
                            field("TopicId", UUID, "13+"),
                            arrayOf("Partitions", INT32, "7+")),
                    field("RackId", STRING, "11+")),
            Schema.of("FetchResponse", "12+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    field("ErrorCode", INT16, "7+"),
                    field("SessionId", INT32, "7+"),
                    array("Responses", "0+",
                            field("Topic", STRING, "0-12"),
                            field("TopicId", UUID, "13+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"),
                                    field("HighWatermark", INT64, "0+"),
                                    field("LastStableOffset", INT64, "4+").fallback(-1L),
                                    field("LogStartOffset", INT64, "5+").fallback(-1L),
                                    struct("DivergingEpoch", "12+",
                                            field("Epoch", INT32, "12+").fallback(-1),
                                            field("EndOffset", INT64, "12+").fallback(-1L)).tagged(0),
                                    struct("CurrentLeader", "12+",
                                            field("LeaderId", INT32, "12+").fallback(-1),
                                            field("LeaderEpoch", INT32, "12+").fallback(-1)).tagged(1),
                                    struct("SnapshotId", "12+",
                                            field("EndOffset", INT64, "0+").fallback(-1L),
                                            field("Epoch", INT32, "0+").fallback(-1)).tagged(2),
                                    array("AbortedTransactions", "4+",
                                            field("ProducerId", INT64, "4+"),
                                            field("FirstOffset", INT64, "4+")).nullable("4+"),
                                    field("PreferredReadReplica", INT32, "11+").fallback(-1),
                                    field("Records", RECORDS, "0+").nullable("0+"))),
                    array("NodeEndpoints", "16+",
                            field("NodeId", INT32, "16+"),
                            field("Host", STRING, "16+"),
                            field("Port", INT32, "16+"),
                            field("Rack", STRING, "16+").nullable("16+").fallback(null)).tagged(0))),

    LIST_OFFSETS(2, "ListOffsets", 1, 11,
            Schema.of("ListOffsetsRequest", "6+",
                    field("ReplicaId", INT32, "0+"),
                    field("IsolationLevel", INT8, "2+"),
                    array("Topics", "0+",
                            field("Name", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("CurrentLeaderEpoch", INT32, "4+").fallback(-1),
                                    field("Timestamp", INT64, "0+"))),
                    field("TimeoutMs", INT32, "10+")),
            Schema.of("ListOffsetsResponse", "6+",
                    field("ThrottleTimeMs", INT32, "2+"),
                    array("Topics", "0+",
                            field("Name", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"),
                                    field("Timestamp", INT64, "1+").fallback(-1L),
                                    field("Offset", INT64, "1+").fallback(-1L),
                                    field("LeaderEpoch", INT32, "4+").fallback(-1))))),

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
                                    field("IsSensitive", BOOL, "5+")).nullable("5+")))),

    INIT_PRODUCER_ID(22, "InitProducerId", 0, 5,
            Schema.of("InitProducerIdRequest", "2+",
                    field("TransactionalId", STRING, "0+").nullable("0+"),
                    field("TransactionTimeoutMs", INT32, "0+"),
                    field("ProducerId", INT64, "3+").fallback(-1L),
                    field("ProducerEpoch", INT16, "3+").fallback((short) -1)),
            Schema.of("InitProducerIdResponse", "2+",
                    field("ThrottleTimeMs", INT32, "0+"),
                    field("ErrorCode", INT16, "0+"),
                    field("ProducerId", INT64, "0+").fallback(-1L),
                    field("ProducerEpoch", INT16, "0+")));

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
