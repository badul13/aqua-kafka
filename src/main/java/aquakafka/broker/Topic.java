package aquakafka.broker;

import aquakafka.cluster.ClusterImage;
import aquakafka.protocol.ErrorCode;
import aquakafka.replica.Replica;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** 토픽 하나 - 파티션 번호는 0부터 연속 */
public record Topic(String name, UUID id, long createdAt, List<Partition> partitions) {

    /**
     * @param topic    토픽 이름
     * @param assigned 컨트롤러가 정한 배치
     * @param leading  이 브로커가 리더
     * @param stored   이 브로커에 있는 사본 - 맡지 않았거나 열지 못했으면 없음
     */
    public record Partition(String topic, ClusterImage.Partition assigned, boolean leading,
                            Optional<Replica> stored) {

        /** 쓰고 읽어도 되는지 확인한 뒤에만 */
        public Replica replica() {
            return stored.orElseThrow();
        }

        public PartitionLog log() {
            return replica().log();
        }

        public int index() {
            return assigned.index();
        }

        /** 맡은 브로커가 없으면 -1 */
        public int leader() {
            return assigned.leader();
        }

        public int leaderEpoch() {
            return assigned.leaderEpoch();
        }

        public List<Integer> replicas() {
            return assigned.replicas();
        }

        public List<Integer> isr() {
            return assigned.isr();
        }

        /**
         * 이 브로커가 쓰고 읽어도 되는지 (Partition.localLogWithEpochOrThrow)
         *
         * @param known 클라이언트가 아는 리더 교체 횟수 - -1 이면 검사 안 함
         */
        ErrorCode refusal(int known) {
            if (!leading) {
                return ErrorCode.NOT_LEADER_OR_FOLLOWER;
            }
            if (stored.isEmpty()) {
                return ErrorCode.KAFKA_STORAGE_ERROR;
            }
            if (known == -1 || known == leaderEpoch()) {
                return ErrorCode.NONE;
            }
            return known < leaderEpoch() ? ErrorCode.FENCED_LEADER_EPOCH : ErrorCode.UNKNOWN_LEADER_EPOCH;
        }

        void logFailure(String work, IOException e) {
            System.err.printf("[aqua-kafka] %s-%d %s 실패: %s%n", topic, index(), work, e);
        }
    }

    Optional<Partition> partition(int index) {
        return index >= 0 && index < partitions.size() ? Optional.of(partitions.get(index)) : Optional.empty();
    }
}
