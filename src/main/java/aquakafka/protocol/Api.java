package aquakafka.protocol;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.arrayOf;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Field.struct;
import static aquakafka.protocol.Type.BOOL;
import static aquakafka.protocol.Type.BYTES;
import static aquakafka.protocol.Type.INT16;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.INT64;
import static aquakafka.protocol.Type.INT8;
import static aquakafka.protocol.Type.RECORDS;
import static aquakafka.protocol.Type.STRING;
import static aquakafka.protocol.Type.UINT16;
import static aquakafka.protocol.Type.UUID;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * 처리하는 요청 종류 - 브로커끼리 쓰는 것을 빼면 ApiVersions 응답으로 알리는 목록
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

    OFFSET_COMMIT(8, "OffsetCommit", 2, 10,
            Schema.of("OffsetCommitRequest", "8+",
                    field("GroupId", STRING, "0+"),
                    field("GenerationIdOrMemberEpoch", INT32, "1+").fallback(-1),
                    field("MemberId", STRING, "1+"),
                    field("GroupInstanceId", STRING, "7+").nullable("7+").fallback(null),
                    field("RetentionTimeMs", INT64, "2-4").fallback(-1L),
                    array("Topics", "0+",
                            field("Name", STRING, "0-9"),
                            field("TopicId", UUID, "10+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("CommittedOffset", INT64, "0+"),
                                    field("CommittedLeaderEpoch", INT32, "6+").fallback(-1),
                                    field("CommittedMetadata", STRING, "0+").nullable("0+")))),
            Schema.of("OffsetCommitResponse", "8+",
                    field("ThrottleTimeMs", INT32, "3+"),
                    array("Topics", "0+",
                            field("Name", STRING, "0-9"),
                            field("TopicId", UUID, "10+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"))))),

    OFFSET_FETCH(9, "OffsetFetch", 1, 10,
            Schema.of("OffsetFetchRequest", "6+",
                    field("GroupId", STRING, "0-7"),
                    array("Topics", "0-7",
                            field("Name", STRING, "0-7"),
                            arrayOf("PartitionIndexes", INT32, "0-7")).nullable("2-7"),
                    array("Groups", "8+",
                            field("GroupId", STRING, "8+"),
                            field("MemberId", STRING, "9+").nullable("9+").fallback(null),
                            field("MemberEpoch", INT32, "9+").fallback(-1),
                            array("Topics", "8+",
                                    field("Name", STRING, "8-9"),
                                    field("TopicId", UUID, "10+"),
                                    arrayOf("PartitionIndexes", INT32, "8+")).nullable("8+")),
                    field("RequireStable", BOOL, "7+")),
            Schema.of("OffsetFetchResponse", "6+",
                    field("ThrottleTimeMs", INT32, "3+"),
                    array("Topics", "0-7",
                            field("Name", STRING, "0-7"),
                            array("Partitions", "0-7",
                                    field("PartitionIndex", INT32, "0-7"),
                                    field("CommittedOffset", INT64, "0-7"),
                                    field("CommittedLeaderEpoch", INT32, "5-7").fallback(-1),
                                    field("Metadata", STRING, "0-7").nullable("0-7"),
                                    field("ErrorCode", INT16, "0-7"))),
                    field("ErrorCode", INT16, "2-7"),
                    array("Groups", "8+",
                            field("GroupId", STRING, "8+"),
                            array("Topics", "8+",
                                    field("Name", STRING, "8-9"),
                                    field("TopicId", UUID, "10+"),
                                    array("Partitions", "8+",
                                            field("PartitionIndex", INT32, "8+"),
                                            field("CommittedOffset", INT64, "8+"),
                                            field("CommittedLeaderEpoch", INT32, "8+").fallback(-1),
                                            field("Metadata", STRING, "8+").nullable("8+"),
                                            field("ErrorCode", INT16, "8+"))),
                            field("ErrorCode", INT16, "8+")))),

    FIND_COORDINATOR(10, "FindCoordinator", 0, 6,
            Schema.of("FindCoordinatorRequest", "3+",
                    field("Key", STRING, "0-3"),
                    field("KeyType", INT8, "1+"),
                    arrayOf("CoordinatorKeys", STRING, "4+")),
            Schema.of("FindCoordinatorResponse", "3+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    field("ErrorCode", INT16, "0-3"),
                    field("ErrorMessage", STRING, "1-3").nullable("1-3"),
                    field("NodeId", INT32, "0-3"),
                    field("Host", STRING, "0-3"),
                    field("Port", INT32, "0-3"),
                    array("Coordinators", "4+",
                            field("Key", STRING, "4+"),
                            field("NodeId", INT32, "4+"),
                            field("Host", STRING, "4+"),
                            field("Port", INT32, "4+"),
                            field("ErrorCode", INT16, "4+"),
                            field("ErrorMessage", STRING, "4+").nullable("4+")))),

    JOIN_GROUP(11, "JoinGroup", 0, 9,
            Schema.of("JoinGroupRequest", "6+",
                    field("GroupId", STRING, "0+"),
                    field("SessionTimeoutMs", INT32, "0+"),
                    field("RebalanceTimeoutMs", INT32, "1+").fallback(-1),
                    field("MemberId", STRING, "0+"),
                    field("GroupInstanceId", STRING, "5+").nullable("5+").fallback(null),
                    field("ProtocolType", STRING, "0+"),
                    array("Protocols", "0+",
                            field("Name", STRING, "0+"),
                            field("Metadata", BYTES, "0+")),
                    field("Reason", STRING, "8+").nullable("8+").fallback(null)),
            Schema.of("JoinGroupResponse", "6+",
                    field("ThrottleTimeMs", INT32, "2+"),
                    field("ErrorCode", INT16, "0+"),
                    field("GenerationId", INT32, "0+").fallback(-1),
                    field("ProtocolType", STRING, "7+").nullable("7+").fallback(null),
                    field("ProtocolName", STRING, "0+").nullable("7+"),
                    field("Leader", STRING, "0+"),
                    field("SkipAssignment", BOOL, "9+"),
                    field("MemberId", STRING, "0+"),
                    array("Members", "0+",
                            field("MemberId", STRING, "0+"),
                            field("GroupInstanceId", STRING, "5+").nullable("5+").fallback(null),
                            field("Metadata", BYTES, "0+")))),

    HEARTBEAT(12, "Heartbeat", 0, 4,
            Schema.of("HeartbeatRequest", "4+",
                    field("GroupId", STRING, "0+"),
                    field("GenerationId", INT32, "0+"),
                    field("MemberId", STRING, "0+"),
                    field("GroupInstanceId", STRING, "3+").nullable("3+").fallback(null)),
            Schema.of("HeartbeatResponse", "4+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    field("ErrorCode", INT16, "0+"))),

    LEAVE_GROUP(13, "LeaveGroup", 0, 5,
            Schema.of("LeaveGroupRequest", "4+",
                    field("GroupId", STRING, "0+"),
                    field("MemberId", STRING, "0-2"),
                    array("Members", "3+",
                            field("MemberId", STRING, "3+"),
                            field("GroupInstanceId", STRING, "3+").nullable("3+").fallback(null),
                            field("Reason", STRING, "5+").nullable("5+").fallback(null))),
            Schema.of("LeaveGroupResponse", "4+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    field("ErrorCode", INT16, "0+"),
                    array("Members", "3+",
                            field("MemberId", STRING, "3+"),
                            field("GroupInstanceId", STRING, "3+").nullable("3+"),
                            field("ErrorCode", INT16, "3+")))),

    SYNC_GROUP(14, "SyncGroup", 0, 5,
            Schema.of("SyncGroupRequest", "4+",
                    field("GroupId", STRING, "0+"),
                    field("GenerationId", INT32, "0+"),
                    field("MemberId", STRING, "0+"),
                    field("GroupInstanceId", STRING, "3+").nullable("3+").fallback(null),
                    field("ProtocolType", STRING, "5+").nullable("5+").fallback(null),
                    field("ProtocolName", STRING, "5+").nullable("5+").fallback(null),
                    array("Assignments", "0+",
                            field("MemberId", STRING, "0+"),
                            field("Assignment", BYTES, "0+"))),
            Schema.of("SyncGroupResponse", "4+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    field("ErrorCode", INT16, "0+"),
                    field("ProtocolType", STRING, "5+").nullable("5+").fallback(null),
                    field("ProtocolName", STRING, "5+").nullable("5+").fallback(null),
                    field("Assignment", BYTES, "0+"))),

    DESCRIBE_GROUPS(15, "DescribeGroups", 0, 6,
            Schema.of("DescribeGroupsRequest", "5+",
                    arrayOf("Groups", STRING, "0+"),
                    field("IncludeAuthorizedOperations", BOOL, "3+")),
            Schema.of("DescribeGroupsResponse", "5+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    array("Groups", "0+",
                            field("ErrorCode", INT16, "0+"),
                            field("ErrorMessage", STRING, "6+").nullable("6+").fallback(null),
                            field("GroupId", STRING, "0+"),
                            field("GroupState", STRING, "0+"),
                            field("ProtocolType", STRING, "0+"),
                            field("ProtocolData", STRING, "0+"),
                            array("Members", "0+",
                                    field("MemberId", STRING, "0+"),
                                    field("GroupInstanceId", STRING, "4+").nullable("4+").fallback(null),
                                    field("ClientId", STRING, "0+"),
                                    field("ClientHost", STRING, "0+"),
                                    field("MemberMetadata", BYTES, "0+"),
                                    field("MemberAssignment", BYTES, "0+")),
                            field("AuthorizedOperations", INT32, "3+").fallback(Integer.MIN_VALUE)))),

    LIST_GROUPS(16, "ListGroups", 0, 5,
            Schema.of("ListGroupsRequest", "3+",
                    arrayOf("StatesFilter", STRING, "4+"),
                    arrayOf("TypesFilter", STRING, "5+")),
            Schema.of("ListGroupsResponse", "3+",
                    field("ThrottleTimeMs", INT32, "1+"),
                    field("ErrorCode", INT16, "0+"),
                    array("Groups", "0+",
                            field("GroupId", STRING, "0+"),
                            field("ProtocolType", STRING, "0+"),
                            field("GroupState", STRING, "4+"),
                            field("GroupType", STRING, "5+")))),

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
                    field("ProducerEpoch", INT16, "0+"))),

    DELETE_GROUPS(42, "DeleteGroups", 0, 2,
            Schema.of("DeleteGroupsRequest", "2+",
                    arrayOf("GroupsNames", STRING, "0+")),
            Schema.of("DeleteGroupsResponse", "2+",
                    field("ThrottleTimeMs", INT32, "0+"),
                    array("Results", "0+",
                            field("GroupId", STRING, "0+"),
                            field("ErrorCode", INT16, "0+")))),

    OFFSET_DELETE(47, "OffsetDelete", 0, 0,
            Schema.of("OffsetDeleteRequest", "none",
                    field("GroupId", STRING, "0+"),
                    array("Topics", "0+",
                            field("Name", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+")))),
            Schema.of("OffsetDeleteResponse", "none",
                    field("ErrorCode", INT16, "0+"),
                    field("ThrottleTimeMs", INT32, "0+"),
                    array("Topics", "0+",
                            field("Name", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"))))),

    VOTE(52, "Vote", 0, 2,
            Schema.of("VoteRequest", "0+",
                    field("ClusterId", STRING, "0+").nullable("0+").fallback(null),
                    field("VoterId", INT32, "1+").fallback(-1),
                    array("Topics", "0+",
                            field("TopicName", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ReplicaEpoch", INT32, "0+"),
                                    field("ReplicaId", INT32, "0+"),
                                    field("ReplicaDirectoryId", UUID, "1+"),
                                    field("VoterDirectoryId", UUID, "1+"),
                                    field("LastOffsetEpoch", INT32, "0+"),
                                    field("LastOffset", INT64, "0+"),
                                    field("PreVote", BOOL, "2+")))),
            Schema.of("VoteResponse", "0+",
                    field("ErrorCode", INT16, "0+"),
                    array("Topics", "0+",
                            field("TopicName", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"),
                                    field("LeaderId", INT32, "0+"),
                                    field("LeaderEpoch", INT32, "0+"),
                                    field("VoteGranted", BOOL, "0+"))),
                    nodeEndpoints("1+"))),

    BEGIN_QUORUM_EPOCH(53, "BeginQuorumEpoch", 0, 1,
            Schema.of("BeginQuorumEpochRequest", "1+",
                    field("ClusterId", STRING, "0+").nullable("0+").fallback(null),
                    field("VoterId", INT32, "1+").fallback(-1),
                    array("Topics", "0+",
                            field("TopicName", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("VoterDirectoryId", UUID, "1+"),
                                    field("LeaderId", INT32, "0+"),
                                    field("LeaderEpoch", INT32, "0+"))),
                    leaderEndpoints()),
            Schema.of("BeginQuorumEpochResponse", "1+",
                    field("ErrorCode", INT16, "0+"),
                    quorumResult(),
                    nodeEndpoints("1+"))),

    END_QUORUM_EPOCH(54, "EndQuorumEpoch", 0, 1,
            Schema.of("EndQuorumEpochRequest", "1+",
                    field("ClusterId", STRING, "0+").nullable("0+").fallback(null),
                    array("Topics", "0+",
                            field("TopicName", STRING, "0+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("LeaderId", INT32, "0+"),
                                    field("LeaderEpoch", INT32, "0+"),
                                    arrayOf("PreferredSuccessors", INT32, "0"),
                                    array("PreferredCandidates", "1+",
                                            field("CandidateId", INT32, "1+"),
                                            field("CandidateDirectoryId", UUID, "1+")))),
                    leaderEndpoints()),
            Schema.of("EndQuorumEpochResponse", "1+",
                    field("ErrorCode", INT16, "0+"),
                    quorumResult(),
                    nodeEndpoints("1+"))),

    ALTER_PARTITION(56, "AlterPartition", 2, 3,
            Schema.of("AlterPartitionRequest", "0+",
                    field("BrokerId", INT32, "0+"),
                    field("BrokerEpoch", INT64, "0+").fallback(-1L),
                    array("Topics", "0+",
                            field("TopicId", UUID, "2+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("LeaderEpoch", INT32, "0+"),
                                    arrayOf("NewIsr", INT32, "0-2"),
                                    array("NewIsrWithEpochs", "3+",
                                            field("BrokerId", INT32, "3+"),
                                            field("BrokerEpoch", INT64, "3+").fallback(-1L)),
                                    field("LeaderRecoveryState", INT8, "1+"),
                                    field("PartitionEpoch", INT32, "0+")))),
            Schema.of("AlterPartitionResponse", "0+",
                    field("ThrottleTimeMs", INT32, "0+"),
                    field("ErrorCode", INT16, "0+"),
                    array("Topics", "0+",
                            field("TopicId", UUID, "2+"),
                            array("Partitions", "0+",
                                    field("PartitionIndex", INT32, "0+"),
                                    field("ErrorCode", INT16, "0+"),
                                    field("LeaderId", INT32, "0+"),
                                    field("LeaderEpoch", INT32, "0+"),
                                    arrayOf("Isr", INT32, "0+"),
                                    field("LeaderRecoveryState", INT8, "1+"),
                                    field("PartitionEpoch", INT32, "0+"))))),

    ENVELOPE(58, "Envelope", 0, 0,
            Schema.of("EnvelopeRequest", "0+",
                    field("RequestData", BYTES, "0+"),
                    field("RequestPrincipal", BYTES, "0+").nullable("0+").fallback(null),
                    field("ClientHostAddress", BYTES, "0+")),
            Schema.of("EnvelopeResponse", "0+",
                    field("ResponseData", BYTES, "0+").nullable("0+").fallback(null),
                    field("ErrorCode", INT16, "0+"))),

    BROKER_REGISTRATION(62, "BrokerRegistration", 0, 4,
            Schema.of("BrokerRegistrationRequest", "0+",
                    field("BrokerId", INT32, "0+"),
                    field("ClusterId", STRING, "0+"),
                    field("IncarnationId", UUID, "0+"),
                    array("Listeners", "0+",
                            field("Name", STRING, "0+"),
                            field("Host", STRING, "0+"),
                            field("Port", UINT16, "0+"),
                            field("SecurityProtocol", INT16, "0+")),
                    array("Features", "0+",
                            field("Name", STRING, "0+"),
                            field("MinSupportedVersion", INT16, "0+"),
                            field("MaxSupportedVersion", INT16, "0+")),
                    field("Rack", STRING, "0+").nullable("0+").fallback(null),
                    field("IsMigratingZkBroker", BOOL, "1+"),
                    arrayOf("LogDirs", UUID, "2+"),
                    field("PreviousBrokerEpoch", INT64, "3+").fallback(-1L)),
            Schema.of("BrokerRegistrationResponse", "0+",
                    field("ThrottleTimeMs", INT32, "0+"),
                    field("ErrorCode", INT16, "0+"),
                    field("BrokerEpoch", INT64, "0+").fallback(-1L))),

    BROKER_HEARTBEAT(63, "BrokerHeartbeat", 0, 1,
            Schema.of("BrokerHeartbeatRequest", "0+",
                    field("BrokerId", INT32, "0+"),
                    field("BrokerEpoch", INT64, "0+").fallback(-1L),
                    field("CurrentMetadataOffset", INT64, "0+"),
                    field("WantFence", BOOL, "0+"),
                    field("WantShutDown", BOOL, "0+"),
                    arrayOf("OfflineLogDirs", UUID, "1+").tagged(0)),
            Schema.of("BrokerHeartbeatResponse", "0+",
                    field("ThrottleTimeMs", INT32, "0+"),
                    field("ErrorCode", INT16, "0+"),
                    field("IsCaughtUp", BOOL, "0+"),
                    field("IsFenced", BOOL, "0+").fallback(true),
                    field("ShouldShutDown", BOOL, "0+"))),

    ALLOCATE_PRODUCER_IDS(67, "AllocateProducerIds", 0, 0,
            Schema.of("AllocateProducerIdsRequest", "0+",
                    field("BrokerId", INT32, "0+"),
                    field("BrokerEpoch", INT64, "0+").fallback(-1L)),
            Schema.of("AllocateProducerIdsResponse", "0+",
                    field("ThrottleTimeMs", INT32, "0+"),
                    field("ErrorCode", INT16, "0+"),
                    field("ProducerIdStart", INT64, "0+"),
                    field("ProducerIdLen", INT32, "0+")));

    /** 브로커끼리만 쓰는 요청 - 클라이언트에게는 알리지 않음 */
    private static final Set<Api> INTERNAL = Set.of(VOTE, BEGIN_QUORUM_EPOCH, END_QUORUM_EPOCH, ALTER_PARTITION,
            ENVELOPE, BROKER_REGISTRATION, BROKER_HEARTBEAT, ALLOCATE_PRODUCER_IDS);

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

    /** 답을 못 하는 대신 알려 주는 브로커들의 주소 */
    private static Field nodeEndpoints(String versions) {
        return array("NodeEndpoints", versions,
                field("NodeId", INT32, versions),
                field("Host", STRING, versions),
                field("Port", UINT16, versions)).tagged(0);
    }

    private static Field leaderEndpoints() {
        return array("LeaderEndpoints", "1+",
                field("Name", STRING, "1+"),
                field("Host", STRING, "1+"),
                field("Port", UINT16, "1+"));
    }

    private static Field quorumResult() {
        return array("Topics", "0+",
                field("TopicName", STRING, "0+"),
                array("Partitions", "0+",
                        field("PartitionIndex", INT32, "0+"),
                        field("ErrorCode", INT16, "0+"),
                        field("LeaderId", INT32, "0+"),
                        field("LeaderEpoch", INT32, "0+")));
    }

    /** 클라이언트에게 알리는 종류 */
    public static List<Api> open() {
        return Arrays.stream(values()).filter(api -> !api.internal()).toList();
    }

    public boolean internal() {
        return INTERNAL.contains(this);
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
