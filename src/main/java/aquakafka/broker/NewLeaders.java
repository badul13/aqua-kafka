package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterImage;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** 리더가 아니라고 답할 때 지금 리더도 함께 - 클라이언트가 다시 조회하지 않고 바로 옮겨 가게 (KIP-951) */
final class NewLeaders {

    private final ClusterImage cluster;
    private final Set<ErrorCode> reasons;
    private final Map<Integer, Struct> nodes = new TreeMap<>();

    /** @param reasons 리더를 알려 줄 오류 */
    NewLeaders(ClusterImage cluster, ErrorCode... reasons) {
        this.cluster = cluster;
        this.reasons = EnumSet.copyOf(List.of(reasons));
    }

    /** @param result 이 파티션의 응답 - 다른 결과면 그대로 */
    void tell(Struct result, Topic.Partition partition) {
        if (!reasons.contains(ErrorCode.of(result.int16(ERROR_CODE)))) {
            return;
        }
        result.set(CURRENT_LEADER, new Struct().set(LEADER_ID, partition.leader())
                .set(LEADER_EPOCH, partition.leaderEpoch()));
        cluster.member(partition.leader()).filter(ClusterImage.Member::alive).ifPresent(leader ->
                nodes.put(leader.id(), new Struct().set(NODE_ID, leader.id()).set(HOST, leader.host())
                        .set(PORT, leader.port())));
    }

    /** 알려 준 리더들의 주소 */
    List<Struct> nodes() {
        return List.copyOf(nodes.values());
    }
}
