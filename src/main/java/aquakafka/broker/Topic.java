package aquakafka.broker;

import aquakafka.protocol.ErrorCode;

import java.util.List;
import java.util.UUID;

/** 토픽 하나 - 파티션 번호는 0부터 연속 */
public record Topic(String name, UUID id, long createdAt, List<Partition> partitions) {

    /**
     * @param replicas 사본을 가진 브로커 - 첫 번째가 선호 리더
     * @param isr      리더를 따라잡은 사본
     */
    public record Partition(int index, int leader, int leaderEpoch, List<Integer> replicas, List<Integer> isr) {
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
