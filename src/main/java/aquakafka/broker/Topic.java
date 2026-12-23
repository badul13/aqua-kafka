package aquakafka.broker;

import aquakafka.cluster.ClusterImage;
import aquakafka.protocol.ErrorCode;
import aquakafka.replica.Replica;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/** 토픽 하나 - 파티션 번호는 0부터 연속 */
public record Topic(String name, UUID id, long createdAt, List<Partition> partitions) {

    /**
     * @param assigned 컨트롤러가 정한 배치
     * @param leading  이 브로커가 리더
     * @param replica  이 브로커에 사본이 없거나 열지 못했으면 null
     */
    public record Partition(ClusterImage.Partition assigned, boolean leading, Replica replica) {

        /** 사본이 없으면 null */
        public PartitionLog log() {
            return replica == null ? null : replica.log();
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
         * @return 문제없으면 null
         */
        ErrorCode refusal(int known) {
            if (!leading) {
                return ErrorCode.NOT_LEADER_OR_FOLLOWER;
            }
            if (replica == null) {
                return ErrorCode.KAFKA_STORAGE_ERROR;
            }
            if (known == -1 || known == leaderEpoch()) {
                return null;
            }
            return known < leaderEpoch() ? ErrorCode.FENCED_LEADER_EPOCH : ErrorCode.UNKNOWN_LEADER_EPOCH;
        }
    }

    /** 없는 번호면 null */
    Partition partition(int index) {
        return index >= 0 && index < partitions.size() ? partitions.get(index) : null;
    }

    void logFailure(Partition partition, String work, IOException e) {
        System.err.printf("[aqua-kafka] %s-%d %s 실패: %s%n", name, partition.index(), work, e);
    }
}
