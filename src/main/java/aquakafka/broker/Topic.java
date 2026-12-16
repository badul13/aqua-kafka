package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/** 토픽 하나 - 파티션 번호는 0부터 연속 */
public record Topic(String name, UUID id, long createdAt, List<Partition> partitions) {

    /**
     * @param replicas 사본을 가진 브로커 - 첫 번째가 선호 리더
     * @param isr      리더를 따라잡은 사본
     */
    public record Partition(int index, int leader, int leaderEpoch, List<Integer> replicas, List<Integer> isr,
                            PartitionLog log) {

        /**
         * @param known 클라이언트가 아는 리더 교체 횟수 - -1 이면 검사 안 함
         * @return 문제없으면 null
         */
        ErrorCode checkEpoch(int known) {
            if (known == -1 || known == leaderEpoch) {
                return null;
            }
            return known < leaderEpoch ? ErrorCode.FENCED_LEADER_EPOCH : ErrorCode.UNKNOWN_LEADER_EPOCH;
        }
    }

    /** 없는 번호면 null */
    Partition partition(int index) {
        return index >= 0 && index < partitions.size() ? partitions.get(index) : null;
    }

    void logFailure(Partition partition, String work, IOException e) {
        System.err.printf("[aqua-kafka] %s-%d %s 실패: %s%n", name, partition.index(), work, e);
    }

    /** 이름·개수 거절 사유 - error 는 응답 코드, 메시지는 응답에 그대로 */
    public static final class Rejected extends RuntimeException {

        private final ErrorCode error;

        Rejected(ErrorCode error, String message) {
            super(message);
            this.error = error;
        }

        ErrorCode error() {
            return error;
        }
    }
}
