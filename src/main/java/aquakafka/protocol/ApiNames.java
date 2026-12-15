package aquakafka.protocol;

import java.util.Map;

/** 아직 처리하지 않는 요청의 이름 - 거절 기록 표시용 */
public final class ApiNames {

    private static final Map<Integer, String> NAMES = Map.ofEntries(
            Map.entry(0, "Produce"), Map.entry(1, "Fetch"), Map.entry(2, "ListOffsets"),
            Map.entry(8, "OffsetCommit"), Map.entry(9, "OffsetFetch"), Map.entry(10, "FindCoordinator"),
            Map.entry(11, "JoinGroup"), Map.entry(12, "Heartbeat"), Map.entry(13, "LeaveGroup"),
            Map.entry(14, "SyncGroup"), Map.entry(15, "DescribeGroups"), Map.entry(16, "ListGroups"),
            Map.entry(17, "SaslHandshake"), Map.entry(20, "DeleteTopics"), Map.entry(21, "DeleteRecords"),
            Map.entry(22, "InitProducerId"), Map.entry(23, "OffsetForLeaderEpoch"),
            Map.entry(24, "AddPartitionsToTxn"), Map.entry(25, "AddOffsetsToTxn"), Map.entry(26, "EndTxn"),
            Map.entry(28, "TxnOffsetCommit"), Map.entry(29, "DescribeAcls"), Map.entry(32, "DescribeConfigs"),
            Map.entry(35, "DescribeLogDirs"), Map.entry(37, "CreatePartitions"), Map.entry(42, "DeleteGroups"),
            Map.entry(43, "ElectLeaders"), Map.entry(44, "IncrementalAlterConfigs"),
            Map.entry(46, "ListPartitionReassignments"), Map.entry(55, "DescribeQuorum"),
            Map.entry(60, "DescribeCluster"), Map.entry(68, "ConsumerGroupHeartbeat"),
            Map.entry(69, "ConsumerGroupDescribe"), Map.entry(71, "GetTelemetrySubscriptions"),
            Map.entry(74, "ListConfigResources"), Map.entry(75, "DescribeTopicPartitions"));

    private ApiNames() {
    }

    public static String of(int key) {
        Api api = Api.of(key);
        return api != null ? api.label() : NAMES.getOrDefault(key, "ApiKey " + key);
    }
}
