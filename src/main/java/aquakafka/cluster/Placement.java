package aquakafka.cluster;

import aquakafka.protocol.ErrorCode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * 파티션마다 사본을 둘 브로커 고르기 - 파티션 번호마다 한 칸씩 밀어 고르게 (StripedReplicaPlacer)
 * 켜진 브로커 먼저, 모자라면 꺼진 브로커
 */
final class Placement {

    private Placement() {
    }

    /** @throws Rejected 브로커 수가 모자람 */
    static List<List<Integer>> of(Collection<ClusterImage.Member> members, int partitions, int replicas) {
        List<Integer> active = new ArrayList<>(ids(members, true));
        List<Integer> inactive = new ArrayList<>(ids(members, false));
        if (active.isEmpty()) {
            throw refused(replicas, "All brokers are currently fenced or have all their log directories cordoned.");
        }
        if (replicas > members.size()) {
            throw refused(replicas, "The target replication factor of " + replicas
                    + " cannot be reached because only " + members.size()
                    + " broker(s) are registered or some brokers have all their log directories cordoned.");
        }
        List<List<Integer>> placed = new ArrayList<>(partitions);
        for (int partition = 0; partition < partitions; partition++) {
            // 한 바퀴 돌 때마다 순서를 섞음 - 늘 같은 짝이 되지 않게
            if (partition % active.size() == 0) {
                Collections.shuffle(active);
                Collections.shuffle(inactive);
            }
            List<Integer> brokers = new ArrayList<>(replicas);
            for (int i = 0; i < replicas; i++) {
                brokers.add(i < active.size() ? active.get((partition + i) % active.size())
                        : inactive.get((partition + i) % inactive.size()));
            }
            placed.add(List.copyOf(brokers));
        }
        return placed;
    }

    private static List<Integer> ids(Collection<ClusterImage.Member> members, boolean active) {
        return members.stream().filter(member -> member.active() == active).map(ClusterImage.Member::id).toList();
    }

    private static Rejected refused(int replicas, String reason) {
        return new Rejected(ErrorCode.INVALID_REPLICATION_FACTOR,
                "Unable to replicate the partition " + replicas + " time(s): " + reason);
    }
}
