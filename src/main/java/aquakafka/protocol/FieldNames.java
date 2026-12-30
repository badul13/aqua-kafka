package aquakafka.protocol;

import static aquakafka.protocol.FieldName.*;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;

/**
 * 메시지와 저장 기록에 나오는 필드 이름 전부 - 정의하는 쪽과 쓰는 쪽이 같은 상수를 봄
 * 상수 이름은 정의의 이름 그대로 - 이름은 같고 타입이 다른 것만 뜻을 덧붙임
 */
public final class FieldNames {

    public static final FieldName<Boolean> ALLOW_AUTO_TOPIC_CREATION = bool("AllowAutoTopicCreation");
    public static final FieldName<Boolean> FENCED = bool("Fenced");
    public static final FieldName<Boolean> INCLUDE_AUTHORIZED_OPERATIONS = bool("IncludeAuthorizedOperations");
    public static final FieldName<Boolean> INCLUDE_CLUSTER_AUTHORIZED_OPERATIONS =
            bool("IncludeClusterAuthorizedOperations");
    public static final FieldName<Boolean> INCLUDE_DOCUMENTATION = bool("IncludeDocumentation");
    public static final FieldName<Boolean> INCLUDE_SYNONYMS = bool("IncludeSynonyms");
    public static final FieldName<Boolean> INCLUDE_TOPIC_AUTHORIZED_OPERATIONS =
            bool("IncludeTopicAuthorizedOperations");
    public static final FieldName<Boolean> IN_CONTROLLED_SHUTDOWN = bool("InControlledShutdown");
    public static final FieldName<Boolean> IS_CAUGHT_UP = bool("IsCaughtUp");
    public static final FieldName<Boolean> IS_FENCED = bool("IsFenced");
    public static final FieldName<Boolean> IS_INTERNAL = bool("IsInternal");
    public static final FieldName<Boolean> IS_MIGRATING_ZK_BROKER = bool("IsMigratingZkBroker");
    public static final FieldName<Boolean> IS_SENSITIVE = bool("IsSensitive");
    public static final FieldName<Boolean> PRE_VOTE = bool("PreVote");
    public static final FieldName<Boolean> READ_ONLY = bool("ReadOnly");
    public static final FieldName<Boolean> REQUIRE_STABLE = bool("RequireStable");
    public static final FieldName<Boolean> SHOULD_SHUT_DOWN = bool("ShouldShutDown");
    public static final FieldName<Boolean> SKIP_ASSIGNMENT = bool("SkipAssignment");
    public static final FieldName<Boolean> VALIDATE_ONLY = bool("ValidateOnly");
    public static final FieldName<Boolean> VOTE_GRANTED = bool("VoteGranted");
    public static final FieldName<Boolean> WANT_FENCE = bool("WantFence");
    public static final FieldName<Boolean> WANT_SHUT_DOWN = bool("WantShutDown");
    public static final FieldName<Boolean> ZK_MIGRATION_READY = bool("ZkMigrationReady");

    public static final FieldName<Byte> CONFIG_SOURCE = int8("ConfigSource");
    public static final FieldName<Byte> CONFIG_TYPE = int8("ConfigType");
    public static final FieldName<Byte> FENCED_CHANGE = int8("Fenced");
    public static final FieldName<Byte> IN_CONTROLLED_SHUTDOWN_CHANGE = int8("InControlledShutdown");
    public static final FieldName<Byte> ISOLATION_LEVEL = int8("IsolationLevel");
    public static final FieldName<Byte> KEY_TYPE = int8("KeyType");
    public static final FieldName<Byte> LEADER_RECOVERY_STATE = int8("LeaderRecoveryState");
    public static final FieldName<Byte> MAGIC = int8("Magic");
    public static final FieldName<Byte> RESOURCE_TYPE = int8("ResourceType");
    public static final FieldName<Byte> SOURCE = int8("Source");

    public static final FieldName<Short> ACKS = int16("Acks");
    public static final FieldName<Short> API_KEY = int16("ApiKey");
    public static final FieldName<Short> ATTRIBUTES = int16("Attributes");
    public static final FieldName<Short> ERROR_CODE = int16("ErrorCode");
    public static final FieldName<Short> MAX_SUPPORTED_VERSION = int16("MaxSupportedVersion");
    public static final FieldName<Short> MAX_VERSION = int16("MaxVersion");
    public static final FieldName<Short> MAX_VERSION_LEVEL = int16("MaxVersionLevel");
    public static final FieldName<Short> MIN_SUPPORTED_VERSION = int16("MinSupportedVersion");
    public static final FieldName<Short> MIN_VERSION = int16("MinVersion");
    public static final FieldName<Short> MIN_VERSION_LEVEL = int16("MinVersionLevel");
    public static final FieldName<Short> PRODUCER_EPOCH = int16("ProducerEpoch");
    public static final FieldName<Short> REPLICATION_FACTOR = int16("ReplicationFactor");
    public static final FieldName<Short> REQUEST_API_KEY = int16("RequestApiKey");
    public static final FieldName<Short> REQUEST_API_VERSION = int16("RequestApiVersion");
    public static final FieldName<Short> SECURITY_PROTOCOL = int16("SecurityProtocol");
    public static final FieldName<Short> TOPIC_CONFIG_ERROR_CODE = int16("TopicConfigErrorCode");
    public static final FieldName<Short> VERSION = int16("Version");

    public static final FieldName<Integer> AUTHORIZED_OPERATIONS = int32("AuthorizedOperations");
    public static final FieldName<Integer> BASE_SEQUENCE = int32("BaseSequence");
    public static final FieldName<Integer> BATCH_INDEX = int32("BatchIndex");
    public static final FieldName<Integer> BATCH_LENGTH = int32("BatchLength");
    public static final FieldName<Integer> BROKER_ID = int32("BrokerId");
    public static final FieldName<Integer> CANDIDATE_EPOCH = int32("ReplicaEpoch");
    public static final FieldName<Integer> CANDIDATE_ID = int32("CandidateId");
    public static final FieldName<Integer> CLUSTER_AUTHORIZED_OPERATIONS = int32("ClusterAuthorizedOperations");
    public static final FieldName<Integer> COMMITTED_LEADER_EPOCH = int32("CommittedLeaderEpoch");
    public static final FieldName<Integer> CONTROLLER_ID = int32("ControllerId");
    public static final FieldName<Integer> CORRELATION_ID = int32("CorrelationId");
    public static final FieldName<Integer> COUNT = int32("Count");
    public static final FieldName<Integer> CRC = int32("Crc");
    public static final FieldName<Integer> CURRENT_LEADER_EPOCH = int32("CurrentLeaderEpoch");
    public static final FieldName<Integer> EPOCH = int32("Epoch");
    public static final FieldName<Integer> GENERATION = int32("Generation");
    public static final FieldName<Integer> GENERATION_ID = int32("GenerationId");
    public static final FieldName<Integer> GENERATION_ID_OR_MEMBER_EPOCH = int32("GenerationIdOrMemberEpoch");
    public static final FieldName<Integer> INDEX = int32("Index");
    public static final FieldName<Integer> LAST_FETCHED_EPOCH = int32("LastFetchedEpoch");
    public static final FieldName<Integer> LAST_OFFSET_DELTA = int32("LastOffsetDelta");
    public static final FieldName<Integer> LAST_OFFSET_EPOCH = int32("LastOffsetEpoch");
    public static final FieldName<Integer> LEADER = int32("Leader");
    public static final FieldName<Integer> LEADER_EPOCH = int32("LeaderEpoch");
    public static final FieldName<Integer> LEADER_ID = int32("LeaderId");
    public static final FieldName<Integer> MAX_BYTES = int32("MaxBytes");
    public static final FieldName<Integer> MAX_WAIT_MS = int32("MaxWaitMs");
    public static final FieldName<Integer> MEMBER_EPOCH = int32("MemberEpoch");
    public static final FieldName<Integer> MIN_BYTES = int32("MinBytes");
    public static final FieldName<Integer> NODE_ID = int32("NodeId");
    public static final FieldName<Integer> NUM_PARTITIONS = int32("NumPartitions");
    public static final FieldName<Integer> PARTITION = int32("Partition");
    public static final FieldName<Integer> PARTITION_EPOCH = int32("PartitionEpoch");
    public static final FieldName<Integer> PARTITION_ID = int32("PartitionId");
    public static final FieldName<Integer> PARTITION_INDEX = int32("PartitionIndex");
    public static final FieldName<Integer> PARTITION_LEADER_EPOCH = int32("PartitionLeaderEpoch");
    public static final FieldName<Integer> PARTITION_MAX_BYTES = int32("PartitionMaxBytes");
    public static final FieldName<Integer> PORT = int32("Port");
    public static final FieldName<Integer> PREFERRED_READ_REPLICA = int32("PreferredReadReplica");
    public static final FieldName<Integer> PRODUCER_ID_LEN = int32("ProducerIdLen");
    public static final FieldName<Integer> REBALANCE_TIMEOUT = int32("RebalanceTimeout");
    public static final FieldName<Integer> REBALANCE_TIMEOUT_MS = int32("RebalanceTimeoutMs");
    public static final FieldName<Integer> RECORD_COUNT = int32("RecordCount");
    public static final FieldName<Integer> REPLICA_ID = int32("ReplicaId");
    public static final FieldName<Integer> SESSION_EPOCH = int32("SessionEpoch");
    public static final FieldName<Integer> SESSION_ID = int32("SessionId");
    public static final FieldName<Integer> SESSION_TIMEOUT = int32("SessionTimeout");
    public static final FieldName<Integer> SESSION_TIMEOUT_MS = int32("SessionTimeoutMs");
    public static final FieldName<Integer> THROTTLE_TIME_MS = int32("ThrottleTimeMs");
    public static final FieldName<Integer> TIMEOUT_MS = int32("TimeoutMs");
    public static final FieldName<Integer> TOPIC_AUTHORIZED_OPERATIONS = int32("TopicAuthorizedOperations");
    public static final FieldName<Integer> TRANSACTION_TIMEOUT_MS = int32("TransactionTimeoutMs");
    public static final FieldName<Integer> VOTER_ID = int32("VoterId");

    public static final FieldName<Long> BASE_OFFSET = int64("BaseOffset");
    public static final FieldName<Long> BASE_TIMESTAMP = int64("BaseTimestamp");
    public static final FieldName<Long> BROKER_EPOCH = int64("BrokerEpoch");
    public static final FieldName<Long> COMMITTED_OFFSET = int64("CommittedOffset");
    public static final FieldName<Long> COMMIT_TIMESTAMP = int64("CommitTimestamp");
    public static final FieldName<Long> CURRENT_METADATA_OFFSET = int64("CurrentMetadataOffset");
    public static final FieldName<Long> CURRENT_STATE_TIMESTAMP = int64("CurrentStateTimestamp");
    public static final FieldName<Long> END_OFFSET = int64("EndOffset");
    public static final FieldName<Long> EXPIRE_TIMESTAMP = int64("ExpireTimestamp");
    public static final FieldName<Long> FETCH_OFFSET = int64("FetchOffset");
    public static final FieldName<Long> FINALIZED_FEATURES_EPOCH = int64("FinalizedFeaturesEpoch");
    public static final FieldName<Long> FIRST_OFFSET = int64("FirstOffset");
    public static final FieldName<Long> HIGH_WATERMARK = int64("HighWatermark");
    public static final FieldName<Long> LAST_OFFSET = int64("LastOffset");
    public static final FieldName<Long> LAST_STABLE_OFFSET = int64("LastStableOffset");
    public static final FieldName<Long> LOG_APPEND_TIME_MS = int64("LogAppendTimeMs");
    public static final FieldName<Long> LOG_START_OFFSET = int64("LogStartOffset");
    public static final FieldName<Long> MAX_TIMESTAMP = int64("MaxTimestamp");
    public static final FieldName<Long> NEXT_PRODUCER_ID = int64("NextProducerId");
    public static final FieldName<Long> OFFSET = int64("Offset");
    public static final FieldName<Long> PREVIOUS_BROKER_EPOCH = int64("PreviousBrokerEpoch");
    public static final FieldName<Long> PRODUCER_ID = int64("ProducerId");
    public static final FieldName<Long> PRODUCER_ID_START = int64("ProducerIdStart");
    public static final FieldName<Long> REPLICA_EPOCH = int64("ReplicaEpoch");
    public static final FieldName<Long> RETENTION_TIME_MS = int64("RetentionTimeMs");
    public static final FieldName<Long> TIMESTAMP = int64("Timestamp");

    public static final FieldName<UUID> CANDIDATE_DIRECTORY_ID = uuid("CandidateDirectoryId");
    public static final FieldName<UUID> INCARNATION_ID = uuid("IncarnationId");
    public static final FieldName<UUID> REPLICA_DIRECTORY_ID = uuid("ReplicaDirectoryId");
    public static final FieldName<UUID> TOPIC_ID = uuid("TopicId");
    public static final FieldName<UUID> VOTER_DIRECTORY_ID = uuid("VoterDirectoryId");

    public static final FieldName<String> BATCH_INDEX_ERROR_MESSAGE = string("BatchIndexErrorMessage");
    public static final FieldName<String> CLIENT_HOST = string("ClientHost");
    public static final FieldName<String> CLIENT_ID = string("ClientId");
    public static final FieldName<String> CLIENT_SOFTWARE_NAME = string("ClientSoftwareName");
    public static final FieldName<String> CLIENT_SOFTWARE_VERSION = string("ClientSoftwareVersion");
    public static final FieldName<String> CLUSTER_ID = string("ClusterId");
    public static final FieldName<String> COMMITTED_METADATA = string("CommittedMetadata");
    public static final FieldName<String> DOCUMENTATION = string("Documentation");
    public static final FieldName<String> ERROR_MESSAGE = string("ErrorMessage");
    public static final FieldName<String> GROUP = string("Group");
    public static final FieldName<String> GROUP_ID = string("GroupId");
    public static final FieldName<String> GROUP_INSTANCE_ID = string("GroupInstanceId");
    public static final FieldName<String> GROUP_STATE = string("GroupState");
    public static final FieldName<String> GROUP_TYPE = string("GroupType");
    public static final FieldName<String> HOST = string("Host");
    public static final FieldName<String> KEY = string("Key");
    public static final FieldName<String> LEADER_MEMBER = string("Leader");
    public static final FieldName<String> MEMBER_ID = string("MemberId");
    public static final FieldName<String> NAME = string("Name");
    public static final FieldName<String> OFFSET_METADATA = string("Metadata");
    public static final FieldName<String> PROTOCOL = string("Protocol");
    public static final FieldName<String> PROTOCOL_DATA = string("ProtocolData");
    public static final FieldName<String> PROTOCOL_NAME = string("ProtocolName");
    public static final FieldName<String> PROTOCOL_TYPE = string("ProtocolType");
    public static final FieldName<String> RACK = string("Rack");
    public static final FieldName<String> RACK_ID = string("RackId");
    public static final FieldName<String> REASON = string("Reason");
    public static final FieldName<String> RESOURCE_NAME = string("ResourceName");
    public static final FieldName<String> TOPIC = string("Topic");
    public static final FieldName<String> TOPIC_NAME = string("TopicName");
    public static final FieldName<String> TRANSACTIONAL_ID = string("TransactionalId");
    public static final FieldName<String> VALUE = string("Value");

    public static final FieldName<ByteBuffer> ASSIGNMENT = bytes("Assignment");
    public static final FieldName<ByteBuffer> CLIENT_HOST_ADDRESS = bytes("ClientHostAddress");
    public static final FieldName<ByteBuffer> MEMBER_ASSIGNMENT = bytes("MemberAssignment");
    public static final FieldName<ByteBuffer> MEMBER_METADATA = bytes("MemberMetadata");
    public static final FieldName<ByteBuffer> PROTOCOL_METADATA = bytes("Metadata");
    public static final FieldName<ByteBuffer> REQUEST_DATA = bytes("RequestData");
    public static final FieldName<ByteBuffer> REQUEST_PRINCIPAL = bytes("RequestPrincipal");
    public static final FieldName<ByteBuffer> RESPONSE_DATA = bytes("ResponseData");
    public static final FieldName<ByteBuffer> SUBSCRIPTION = bytes("Subscription");
    public static final FieldName<ByteBuffer> USER_DATA = bytes("UserData");

    public static final FieldName<ByteBuffer> RECORDS = records("Records");

    public static final FieldName<Struct> CURRENT_LEADER = struct("CurrentLeader");
    public static final FieldName<Struct> DIVERGING_EPOCH = struct("DivergingEpoch");
    public static final FieldName<Struct> REPLICA_STATE = struct("ReplicaState");
    public static final FieldName<Struct> SNAPSHOT_ID = struct("SnapshotId");

    public static final FieldName<List<Struct>> ABORTED_TRANSACTIONS = structs("AbortedTransactions");
    public static final FieldName<List<Struct>> API_KEYS = structs("ApiKeys");
    public static final FieldName<List<Struct>> ASSIGNED_PARTITIONS = structs("AssignedPartitions");
    public static final FieldName<List<Struct>> ASSIGNMENTS = structs("Assignments");
    public static final FieldName<List<Struct>> BROKERS = structs("Brokers");
    public static final FieldName<List<Struct>> CONFIGS = structs("Configs");
    public static final FieldName<List<Struct>> COORDINATORS = structs("Coordinators");
    public static final FieldName<List<Struct>> END_POINTS = structs("EndPoints");
    public static final FieldName<List<Struct>> FEATURES = structs("Features");
    public static final FieldName<List<Struct>> FINALIZED_FEATURES = structs("FinalizedFeatures");
    public static final FieldName<List<Struct>> FORGOTTEN_TOPICS_DATA = structs("ForgottenTopicsData");
    public static final FieldName<List<Struct>> GRANTING_VOTERS = structs("GrantingVoters");
    public static final FieldName<List<Struct>> GROUPS = structs("Groups");
    public static final FieldName<List<Struct>> LEADER_ENDPOINTS = structs("LeaderEndpoints");
    public static final FieldName<List<Struct>> LISTENERS = structs("Listeners");
    public static final FieldName<List<Struct>> MEMBERS = structs("Members");
    public static final FieldName<List<Struct>> NEW_ISR_WITH_EPOCHS = structs("NewIsrWithEpochs");
    public static final FieldName<List<Struct>> NODE_ENDPOINTS = structs("NodeEndpoints");
    public static final FieldName<List<Struct>> OWNED_PARTITIONS = structs("OwnedPartitions");
    public static final FieldName<List<Struct>> PARTITIONS = structs("Partitions");
    public static final FieldName<List<Struct>> PARTITION_DATA = structs("PartitionData");
    public static final FieldName<List<Struct>> PARTITION_RESPONSES = structs("PartitionResponses");
    public static final FieldName<List<Struct>> PREFERRED_CANDIDATES = structs("PreferredCandidates");
    public static final FieldName<List<Struct>> PROTOCOLS = structs("Protocols");
    public static final FieldName<List<Struct>> RECORD_ERRORS = structs("RecordErrors");
    public static final FieldName<List<Struct>> RESOURCES = structs("Resources");
    public static final FieldName<List<Struct>> RESPONSES = structs("Responses");
    public static final FieldName<List<Struct>> RESULTS = structs("Results");
    public static final FieldName<List<Struct>> SUPPORTED_FEATURES = structs("SupportedFeatures");
    public static final FieldName<List<Struct>> SYNONYMS = structs("Synonyms");
    public static final FieldName<List<Struct>> TOPICS = structs("Topics");
    public static final FieldName<List<Struct>> TOPIC_DATA = structs("TopicData");
    public static final FieldName<List<Struct>> VOTERS = structs("Voters");

    public static final FieldName<List<Integer>> ADDING_REPLICAS = int32s("AddingReplicas");
    public static final FieldName<List<Integer>> BROKER_IDS = int32s("BrokerIds");
    public static final FieldName<List<Integer>> ISR = int32s("Isr");
    public static final FieldName<List<Integer>> ISR_NODES = int32s("IsrNodes");
    public static final FieldName<List<Integer>> NEW_ISR = int32s("NewIsr");
    public static final FieldName<List<Integer>> OFFLINE_REPLICAS = int32s("OfflineReplicas");
    public static final FieldName<List<Integer>> PARTITION_INDEXES = int32s("PartitionIndexes");
    public static final FieldName<List<Integer>> PARTITION_NUMBERS = int32s("Partitions");
    public static final FieldName<List<Integer>> PREFERRED_SUCCESSORS = int32s("PreferredSuccessors");
    public static final FieldName<List<Integer>> REMOVING_REPLICAS = int32s("RemovingReplicas");
    public static final FieldName<List<Integer>> REPLICAS = int32s("Replicas");
    public static final FieldName<List<Integer>> REPLICA_NODES = int32s("ReplicaNodes");

    public static final FieldName<List<String>> CONFIGURATION_KEYS = strings("ConfigurationKeys");
    public static final FieldName<List<String>> COORDINATOR_KEYS = strings("CoordinatorKeys");
    public static final FieldName<List<String>> GROUPS_NAMES = strings("GroupsNames");
    public static final FieldName<List<String>> GROUP_IDS = strings("Groups");
    public static final FieldName<List<String>> STATES_FILTER = strings("StatesFilter");
    public static final FieldName<List<String>> SUBSCRIBED_TOPICS = strings("Topics");
    public static final FieldName<List<String>> TOPIC_NAMES = strings("TopicNames");
    public static final FieldName<List<String>> TYPES_FILTER = strings("TypesFilter");

    public static final FieldName<List<UUID>> LOG_DIRS = uuids("LogDirs");
    public static final FieldName<List<UUID>> OFFLINE_LOG_DIRS = uuids("OfflineLogDirs");

    private FieldNames() {
    }
}
