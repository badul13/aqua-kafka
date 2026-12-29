package aquakafka.cluster;

import aquakafka.protocol.ErrorCode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;

/** 파티션마다 사본을 둘 브로커 - 직접 고르거나 클라이언트가 고른 것을 검사 */
final class Placement {

    private Placement() {
    }

    /**
     * 파티션 번호마다 한 칸씩 밀어 고르게 - 켜진 브로커 먼저, 모자라면 꺼진 브로커 (StripedReplicaPlacer)
     *
     * @throws Rejected 브로커 수가 모자람
     */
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

    /**
     * 클라이언트가 고른 브로커들 (validateManualPartitionAssignment)
     *
     * @param replicas 앞선 파티션의 사본 수 - 첫 파티션이면 없음
     * @throws Rejected 없는 브로커거나 사본 수가 다름
     */
    static void check(ClusterImage image, List<Integer> brokers, OptionalInt replicas) {
        if (brokers.isEmpty()) {
            throw misplaced("includes an empty replica list.");
        }
        Set<Integer> seen = new HashSet<>();
        for (int broker : brokers.stream().sorted().toList()) {
            if (image.member(broker).isEmpty()) {
                throw misplaced("includes broker " + broker + ", but no such broker is registered.");
            }
            if (!seen.add(broker)) {
                throw misplaced("includes the broker " + broker + " more than once.");
            }
        }
        if (replicas.isPresent() && replicas.getAsInt() != brokers.size()) {
            throw misplaced("includes a partition with " + brokers.size() + " replica(s), but this is not consistent"
                    + " with previous partitions, which have " + replicas.getAsInt() + " replica(s).");
        }
    }

    private static Rejected misplaced(String rest) {
        return new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "The manual partition assignment " + rest);
    }

    /** 새 파티션 - 켜진 사본이 처음부터 isr, 그중 첫 번째가 리더 */
    static ClusterImage.Partition partition(ClusterImage image, int index, List<Integer> replicas) {
        List<Integer> isr = replicas.stream().filter(image::active).toList();
        if (isr.isEmpty()) {
            throw new Rejected(ErrorCode.INVALID_REPLICA_ASSIGNMENT, "All brokers specified in the manual partition"
                    + " assignment for partition " + index + " are fenced or in controlled shutdown.");
        }
        return new ClusterImage.Partition(index, List.copyOf(replicas), isr, isr.getFirst(), 0, 0);
    }
}
