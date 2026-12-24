package aquakafka.raft;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.PartitionLog;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** 투표와 메타데이터 복제에 쓰는 요청과 응답의 모양 - 파티션은 늘 메타데이터 로그 하나 */
final class QuorumMessages {

    private static final int FETCH_BYTES = 1024 * 1024;
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    private final Quorum.Config config;

    QuorumMessages(Quorum.Config config) {
        this.config = config;
    }

    // ── 보내는 요청 ──────────────────────────────────────

    /** @param rehearsal 표를 쓰지 않고 이길 수 있는지만 물음 */
    Struct vote(int voter, int epoch, PartitionLog log, boolean rehearsal) {
        return request(new Struct().set(CANDIDATE_EPOCH, epoch).set(REPLICA_ID, config.nodeId())
                .set(REPLICA_DIRECTORY_ID, config.directoryId()).set(LAST_OFFSET_EPOCH, lastEpoch(log))
                .set(LAST_OFFSET, log.endOffset()).set(PRE_VOTE, rehearsal)).set(VOTER_ID, voter);
    }

    Struct begin(int epoch) {
        return request(new Struct().set(LEADER_ID, config.nodeId()).set(LEADER_EPOCH, epoch));
    }

    /** @param candidates 다음 리더로 좋은 순서 */
    Struct end(int epoch, List<Integer> candidates) {
        return request(new Struct().set(LEADER_ID, config.nodeId()).set(LEADER_EPOCH, epoch)
                .set(PREFERRED_CANDIDATES,
                        candidates.stream().map(id -> new Struct().set(CANDIDATE_ID, id)).toList()));
    }

    Struct fetch(int epoch, PartitionLog log, int wait) {
        return new Struct().set(CLUSTER_ID, config.clusterId())
                .set(REPLICA_STATE, new Struct().set(REPLICA_ID, config.nodeId()))
                .set(MAX_WAIT_MS, wait).set(MAX_BYTES, FETCH_BYTES)
                .set(TOPICS, List.of(new Struct().set(TOPIC_ID, Uuids.METADATA).set(PARTITIONS,
                        List.of(new Struct().set(PARTITION, 0).set(CURRENT_LEADER_EPOCH, epoch)
                                .set(FETCH_OFFSET, log.endOffset()).set(LAST_FETCHED_EPOCH, log.lastEpoch())
                                .set(PARTITION_MAX_BYTES, FETCH_BYTES).set(HIGH_WATERMARK, log.highWatermark())))));
    }

    private Struct request(Struct partition) {
        return topics(partition).set(CLUSTER_ID, config.clusterId());
    }

    private static Struct topics(Struct partition) {
        return new Struct().set(TOPICS, List.of(new Struct().set(TOPIC_NAME, Quorum.TOPIC)
                .set(PARTITIONS, List.of(partition.set(PARTITION_INDEX, 0)))));
    }

    // ── 받은 것 ──────────────────────────────────────────

    /** 빈 로그는 0번째 임기로 - 규약에 -1 이 없음 */
    static int lastEpoch(PartitionLog log) {
        return Math.max(0, log.lastEpoch());
    }

    /** @return 요청 전체가 거절됐거나 비었으면 없음 */
    static Optional<Struct> partition(Struct message) {
        return !message.has(TOPICS) || message.structs(TOPICS).isEmpty() ? Optional.empty()
                : Optional.of(message.structs(TOPICS).getFirst().structs(PARTITIONS).getFirst());
    }

    static Struct fetched(Struct answer) {
        return answer.structs(RESPONSES).getFirst().structs(PARTITIONS).getFirst();
    }

    /** @return 읽어 가는 쪽이 밝힌 번호 - 투표자가 아니면 -1 */
    static int fetcher(Struct request) {
        return request.struct(REPLICA_STATE).map(replica -> replica.int32(REPLICA_ID)).orElse(QuorumState.NOBODY);
    }

    boolean otherCluster(Struct request) {
        return !Objects.requireNonNullElse(request.string(CLUSTER_ID), config.clusterId())
                .equals(config.clusterId());
    }

    ErrorCode refusal(Struct request) {
        if (otherCluster(request)) {
            return ErrorCode.INCONSISTENT_CLUSTER_ID;
        }
        boolean metadata = partition(request).filter(one -> one.int32(PARTITION_INDEX) == 0).isPresent()
                && request.structs(TOPICS).getFirst().string(TOPIC_NAME).equals(Quorum.TOPIC);
        return metadata ? ErrorCode.NONE : ErrorCode.INVALID_REQUEST;
    }

    // ── 보내는 응답 ──────────────────────────────────────

    /** @param state 물은 쪽이 새 임기와 리더를 알 수 있게 */
    static Struct answer(ErrorCode error, QuorumState state) {
        return new Struct().error(error).set(LEADER_ID, state.leader()).set(LEADER_EPOCH, state.epoch());
    }

    Struct response(Struct partition, int leader) {
        return topics(partition).error(ErrorCode.NONE).set(NODE_ENDPOINTS, endpoints(leader));
    }

    Struct fetchResponse(Struct partition, int leader) {
        return new Struct().error(ErrorCode.NONE).set(RESPONSES, List.of(new Struct()
                .set(TOPIC_ID, Uuids.METADATA).set(PARTITIONS, List.of(partition.set(PARTITION_INDEX, 0)))))
                .set(NODE_ENDPOINTS, endpoints(leader));
    }

    private List<Struct> endpoints(int leader) {
        return config.voters().stream().filter(voter -> voter.id() == leader).map(voter -> new Struct()
                .set(NODE_ID, voter.id()).set(HOST, voter.host()).set(PORT, voter.port())).toList();
    }

    static Struct refusedFetch(ErrorCode error, QuorumState state) {
        return new Struct().error(error).set(HIGH_WATERMARK, -1L).set(ABORTED_TRANSACTIONS, null)
                .set(CURRENT_LEADER, new Struct().set(LEADER_ID, state.leader()).set(LEADER_EPOCH, state.epoch()))
                .set(RECORDS, EMPTY);
    }

    static Struct records(PartitionLog log, ByteBuffer records) {
        return new Struct().error(ErrorCode.NONE).set(HIGH_WATERMARK, log.highWatermark())
                .set(LAST_STABLE_OFFSET, log.highWatermark()).set(LOG_START_OFFSET, log.startOffset())
                .set(ABORTED_TRANSACTIONS, null).set(RECORDS, records);
    }

    /** 새 기록 없이 */
    static Struct noRecords(PartitionLog log) {
        return records(log, EMPTY);
    }

    /** @param shared 두 로그가 같은 데까지 - 읽어 가는 쪽이 그 뒤를 버리고 다시 읽게 */
    static Struct diverging(PartitionLog log, PartitionLog.EpochEnd shared) {
        return noRecords(log).set(DIVERGING_EPOCH,
                new Struct().set(EPOCH, shared.epoch()).set(END_OFFSET, shared.offset()));
    }
}
