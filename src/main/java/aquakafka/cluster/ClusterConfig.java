package aquakafka.cluster;

import aquakafka.raft.QuorumTiming;
import aquakafka.raft.Voter;

import java.util.List;

/**
 * 클러스터의 기준 - 시간은 모두 밀리초
 *
 * @param voters            투표하는 브로커 전부, 자신 포함 (controller.quorum.voters)
 * @param quorum            컨트롤러를 뽑는 시간 기준
 * @param sessionTimeout    이만큼 소식이 없는 브로커는 제외 (broker.session.timeout.ms)
 * @param heartbeatInterval 브로커가 소식을 보내는 간격 (broker.heartbeat.interval.ms)
 * @param defaultPartitions 개수를 정하지 않은 토픽의 파티션 수 (num.partitions)
 * @param replication       파티션 사본의 기준
 */
public record ClusterConfig(int nodeId, List<Voter> voters, QuorumTiming quorum, int sessionTimeout,
                            int heartbeatInterval, int defaultPartitions, ReplicationConfig replication) {

    public static final int SESSION_TIMEOUT = 9000;
    public static final int HEARTBEAT_INTERVAL = 2000;

    /** 브로커 한 대 */
    public static ClusterConfig standalone(int nodeId, String host, int port, int defaultPartitions) {
        return new ClusterConfig(nodeId, List.of(new Voter(nodeId, host, port)), QuorumTiming.DEFAULT,
                SESSION_TIMEOUT, HEARTBEAT_INTERVAL, defaultPartitions, ReplicationConfig.DEFAULT);
    }
}
