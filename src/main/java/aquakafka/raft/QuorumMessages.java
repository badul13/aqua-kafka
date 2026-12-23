package aquakafka.raft;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.PartitionLog;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

/** 투표와 메타데이터 복제에 쓰는 요청과 응답의 모양 - 파티션은 늘 메타데이터 로그 하나 */
final class QuorumMessages {

    private static final int MAX_BYTES = 1024 * 1024;
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    private final Quorum.Config config;

    QuorumMessages(Quorum.Config config) {
        this.config = config;
    }

    // ── 보내는 요청 ──────────────────────────────────────

    /** @param rehearsal 표를 쓰지 않고 이길 수 있는지만 물음 */
    Struct vote(int voter, int epoch, PartitionLog log, boolean rehearsal) {
        return request(new Struct().set("ReplicaEpoch", epoch).set("ReplicaId", config.nodeId())
                .set("ReplicaDirectoryId", config.directoryId()).set("LastOffsetEpoch", lastEpoch(log))
                .set("LastOffset", log.endOffset()).set("PreVote", rehearsal)).set("VoterId", voter);
    }

    Struct begin(int epoch) {
        return request(new Struct().set("LeaderId", config.nodeId()).set("LeaderEpoch", epoch));
    }

    /** @param candidates 다음 리더로 좋은 순서 */
    Struct end(int epoch, List<Integer> candidates) {
        return request(new Struct().set("LeaderId", config.nodeId()).set("LeaderEpoch", epoch)
                .set("PreferredCandidates",
                        candidates.stream().map(id -> new Struct().set("CandidateId", id)).toList()));
    }

    Struct fetch(int epoch, PartitionLog log, int wait) {
        return new Struct().set("ClusterId", config.clusterId())
                .set("ReplicaState", new Struct().set("ReplicaId", config.nodeId()))
                .set("MaxWaitMs", wait).set("MaxBytes", MAX_BYTES)
                .set("Topics", List.of(new Struct().set("TopicId", Uuids.METADATA).set("Partitions",
                        List.of(new Struct().set("Partition", 0).set("CurrentLeaderEpoch", epoch)
                                .set("FetchOffset", log.endOffset()).set("LastFetchedEpoch", log.lastEpoch())
                                .set("PartitionMaxBytes", MAX_BYTES).set("HighWatermark", log.highWatermark())))));
    }

    private Struct request(Struct partition) {
        return topics(partition).set("ClusterId", config.clusterId());
    }

    private static Struct topics(Struct partition) {
        return new Struct().set("Topics", List.of(new Struct().set("TopicName", Quorum.TOPIC)
                .set("Partitions", List.of(partition.set("PartitionIndex", 0)))));
    }

    // ── 받은 것 ──────────────────────────────────────────

    /** 빈 로그는 0번째 임기로 - 규약에 -1 이 없음 */
    static int lastEpoch(PartitionLog log) {
        return Math.max(0, log.lastEpoch());
    }

    /** @return 요청 전체가 거절됐거나 비었으면 null */
    static Struct partition(Struct message) {
        if (!message.has("Topics") || message.structs("Topics").isEmpty()) {
            return null;
        }
        return message.structs("Topics").getFirst().structs("Partitions").getFirst();
    }

    static Struct fetched(Struct answer) {
        return answer.structs("Responses").getFirst().structs("Partitions").getFirst();
    }

    /** @return 읽어 가는 쪽이 밝힌 번호 - 투표자가 아니면 -1 */
    static int fetcher(Struct request) {
        Struct replica = request.struct("ReplicaState");
        return replica == null ? QuorumState.NOBODY : replica.int32("ReplicaId");
    }

    boolean otherCluster(Struct request) {
        return !Objects.requireNonNullElse(request.string("ClusterId"), config.clusterId())
                .equals(config.clusterId());
    }

    /** @return 문제없으면 null */
    ErrorCode refusal(Struct request) {
        if (otherCluster(request)) {
            return ErrorCode.INCONSISTENT_CLUSTER_ID;
        }
        Struct partition = partition(request);
        boolean metadata = partition != null && partition.int32("PartitionIndex") == 0
                && request.structs("Topics").getFirst().string("TopicName").equals(Quorum.TOPIC);
        return metadata ? null : ErrorCode.INVALID_REQUEST;
    }

    // ── 보내는 응답 ──────────────────────────────────────

    /** @param state 물은 쪽이 새 임기와 리더를 알 수 있게 */
    static Struct answer(ErrorCode error, QuorumState state) {
        return new Struct().error(error).set("LeaderId", state.leader()).set("LeaderEpoch", state.epoch());
    }

    Struct response(Struct partition, int leader) {
        return topics(partition).error(ErrorCode.NONE).set("NodeEndpoints", endpoints(leader));
    }

    Struct fetchResponse(Struct partition, int leader) {
        return new Struct().error(ErrorCode.NONE).set("Responses", List.of(new Struct()
                .set("TopicId", Uuids.METADATA).set("Partitions", List.of(partition.set("PartitionIndex", 0)))))
                .set("NodeEndpoints", endpoints(leader));
    }

    private List<Struct> endpoints(int leader) {
        return config.voters().stream().filter(voter -> voter.id() == leader).map(voter -> new Struct()
                .set("NodeId", voter.id()).set("Host", voter.host()).set("Port", voter.port())).toList();
    }

    static Struct refusedFetch(ErrorCode error, QuorumState state) {
        return new Struct().error(error).set("HighWatermark", -1L).set("AbortedTransactions", null)
                .set("CurrentLeader", new Struct().set("LeaderId", state.leader()).set("LeaderEpoch", state.epoch()))
                .set("Records", EMPTY);
    }

    static Struct records(PartitionLog log, ByteBuffer records) {
        return new Struct().error(ErrorCode.NONE).set("HighWatermark", log.highWatermark())
                .set("LastStableOffset", log.highWatermark()).set("LogStartOffset", log.startOffset())
                .set("AbortedTransactions", null).set("Records", records);
    }

    /** 새 기록 없이 */
    static Struct noRecords(PartitionLog log) {
        return records(log, EMPTY);
    }

    /** @param shared 두 로그가 같은 데까지 - 읽어 가는 쪽이 그 뒤를 버리고 다시 읽게 */
    static Struct diverging(PartitionLog log, PartitionLog.EpochEnd shared) {
        return noRecords(log).set("DivergingEpoch",
                new Struct().set("Epoch", shared.epoch()).set("EndOffset", shared.offset()));
    }
}
