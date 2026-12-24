package aquakafka.raft;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.Struct;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;

/**
 * __cluster_metadata 로그와 그중 과반수가 가져 확정된 데
 * 락은 없음 - Quorum 의 락 안에서만 사용
 */
final class MetadataLog {

    private final PartitionLog log;
    private final Followers followers;
    private final Runnable changed;
    /** 이번 임기의 첫 기록 - 리더인 동안 */
    private long epochStart;

    /** @param changed 새 기록이 생기거나 확정될 때마다 */
    MetadataLog(PartitionLog log, Followers followers, Runnable changed) {
        this.log = log;
        this.followers = followers;
        this.changed = changed;
        log.highWatermark(0);
    }

    // ── 리더일 때 ────────────────────────────────────────

    /** 새 임기의 기록은 지금 끝부터 */
    void beginEpoch() {
        epochStart = log.endOffset();
    }

    /** 앞 임기의 기록은 모두 전했는지 */
    boolean reachedEpoch(long delivered) {
        return delivered > epochStart;
    }

    /**
     * 디스크까지 쓴 뒤에 내 몫의 한 표로 셈
     *
     * @return 마지막 기록의 오프셋
     */
    long append(RecordBatch batch, int epoch) throws IOException {
        long next = log.appendOwn(batch, epoch).nextOffset();
        log.flush();
        commit();
        changed.run();
        return next - 1;
    }

    /** 과반수가 가진 데까지 확정 - 이번 임기의 기록이 하나는 들어가야 앞선 임기의 것도 함께 확정 */
    private void commit() {
        long majority = followers.majority(log.endOffset());
        if (majority > epochStart) {
            confirm(majority);
        }
    }

    /**
     * 다른 브로커가 읽어 감 - 읽으려는 자리 앞까지는 그쪽에도 있음
     *
     * @return 알려 줄 새 기록이나 확정이 있을 때만
     */
    Optional<Struct> read(int fetcher, Struct asked) throws IOException {
        long offset = asked.int64(FETCH_OFFSET);
        Optional<PartitionLog.EpochEnd> shared = divergence(asked.int32(LAST_FETCHED_EPOCH), offset);
        if (shared.isPresent()) {
            return shared.map(end -> QuorumMessages.diverging(log, end));
        }
        if (followers.fetched(fetcher, offset)) {
            commit();
        }
        if (offset >= log.endOffset() && asked.int64(HIGH_WATERMARK) >= log.highWatermark()) {
            return Optional.empty();
        }
        return log.read(offset, asked.int32(PARTITION_MAX_BYTES), true)
                .map(slice -> QuorumMessages.records(log, slice.records()));
    }

    /** 읽어 가는 쪽의 끝이 내 로그에 없으면 같은 데까지 */
    private Optional<PartitionLog.EpochEnd> divergence(int lastEpoch, long offset) {
        return offset == 0 ? Optional.empty() : log.divergence(lastEpoch, offset)
                .map(end -> end.known() ? end : new PartitionLog.EpochEnd(log.lastEpoch(), log.endOffset()));
    }

    // ── 따라갈 때 ────────────────────────────────────────

    void copy(ByteBuffer records, int epoch) throws IOException {
        if (records.hasRemaining()) {
            log.appendCopied(records, epoch);
            log.flush();
        }
    }

    /** 앞으로만 - 막 뽑힌 리더는 아직 나보다 덜 확정했을 수 있음 */
    void confirm(long offset) {
        long next = Math.min(offset, log.endOffset());
        if (next > log.highWatermark()) {
            log.highWatermark(next);
            changed.run();
        }
    }

    /** 리더에 없는 끝을 버림 - 확정되지 않은 기록뿐이라 안전 */
    void cut(PartitionLog.EpochEnd leader) throws IOException {
        long offset = log.commonEnd(leader);
        if (offset < log.highWatermark()) {
            throw new IllegalStateException("확정된 기록까지 어긋남 - " + offset + " < " + log.highWatermark());
        }
        log.truncateTo(offset);
        log.flush();
    }

    // ── 투표할 때 ────────────────────────────────────────

    /** 후보의 기록이 내 것만큼은 있는지 */
    boolean covers(int candidateEpoch, long candidateEnd) {
        int epoch = QuorumMessages.lastEpoch(log);
        return candidateEpoch > epoch || candidateEpoch == epoch && candidateEnd >= log.endOffset();
    }
}
