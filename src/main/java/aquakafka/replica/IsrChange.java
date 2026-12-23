package aquakafka.replica;

import java.util.List;
import java.util.Set;

/**
 * 리더가 컨트롤러에게 부탁한 isr - 확정됐다는 답을 받기 전 (PendingPartitionChange)
 *
 * @param leaderEpoch    부탁할 때의 리더 교체 횟수
 * @param partitionEpoch 부탁할 때 알던 파티션의 번호 - 컨트롤러의 것과 다르면 거절됨
 * @param isr            새 isr
 * @param maximal        답을 받기 전까지 isr 로 볼 사본 - 확정됐는지 모르므로 넓은 쪽
 */
record IsrChange(Replica replica, int leaderEpoch, int partitionEpoch, List<Broker> isr, Set<Integer> maximal) {

    /** @param epoch 등록 번호 - 그 사이에 껐다 켠 브로커를 구분, 모르면 -1 */
    record Broker(int id, long epoch) {
    }

    /** 사본을 빼는 부탁이면 true, 더하는 부탁이면 false */
    boolean shrinks() {
        return isr.size() < maximal.size();
    }
}
