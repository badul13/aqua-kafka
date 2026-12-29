package aquakafka.replica;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.BatchRejected;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 이 브로커가 가진 파티션 사본 하나 (Partition)
 * 리더면 나머지 사본이 어디까지 가져갔는지 보고 확정된 자리(하이 워터마크)를 정함
 * 팔로워면 리더에게서 받은 것을 그대로 저장
 */
public final class Replica {

    private static final long UNKNOWN = -1;
    private static final long NEVER = Long.MIN_VALUE / 2;

    /**
     * 팔로워가 마지막으로 가져간 때의 모습 (ReplicaState)
     *
     * @param endOffset   여기 앞까지는 저장함 - 아직 가져간 적이 없으면 -1
     * @param brokerEpoch 그때의 등록 번호
     * @param caughtUpAt  리더의 끝까지 따라잡았던 마지막 시각
     * @param fetchedAt   마지막으로 가져간 시각
     * @param leaderEnd   그때 리더의 끝
     */
    private record Follower(long endOffset, long brokerEpoch, long caughtUpAt, long fetchedAt, long leaderEnd) {

        static Follower started(long caughtUpAt) {
            return new Follower(UNKNOWN, UNKNOWN, caughtUpAt, NEVER, UNKNOWN);
        }

        Follower fetched(long offset, long epoch, long now, long end) {
            // 지난번에 본 끝까지 왔으면 그때는 따라잡은 것 - 계속 쓰는 중이어도 뒤처졌다고 보지 않게
            long caughtUp = offset >= end ? now : offset >= leaderEnd ? fetchedAt : caughtUpAt;
            return new Follower(offset, epoch, Math.max(caughtUpAt, caughtUp), now, end);
        }

        boolean caughtUp(long end, long now, long lagTimeMax) {
            return endOffset == end || now - caughtUpAt <= lagTimeMax;
        }
    }

    /** 클러스터 어디서나 이 파티션을 가리키는 값 */
    record Id(UUID topic, int partition) {
    }

    /** 리더가 저장한 것이 나머지 사본까지 갔는지 */
    public enum Progress {
        WAITING, DONE,
        /** 저장은 했지만 그 사이에 isr 이 모자라게 됨 */
        TOO_FEW_REPLICAS,
        /** 기다리는 사이에 다른 브로커가 리더가 됨 */
        LEADER_CHANGED,
        TOPIC_DELETED
    }

    /**
     * 팔로워가 이어서 가져올 자리
     *
     * @param lastEpoch 마지막 메시지의 리더 교체 횟수 - 리더가 자기 것과 이어지는지 확인
     */
    record Next(int leaderEpoch, long offset, int lastEpoch) {
    }

    private final int nodeId;
    private final ReplicationConfig config;
    private final Id id;
    private final String topic;
    private final PartitionLog log;
    private final Supplier<ClusterImage> cluster;
    private final Consumer<IsrChange> changes;
    /** 새 메시지나 확정, 리더 교체를 기다리는 쪽 */
    private final Set<Runnable> watchers = ConcurrentHashMap.newKeySet();

    /** 여기부터는 이 객체의 락 안에서 */
    private ClusterImage.Partition assigned;
    private boolean leading;
    private boolean deleted;
    private final Map<Integer, Follower> followers = new HashMap<>();
    /** 답을 기다리는 isr - 없으면 null, 한 번에 하나 */
    private IsrChange pending;
    /** 리더가 된 자리 - 여기까지 확정돼야 앞 리더가 확정한 것을 모두 앎 */
    private long leaderSince;

    /** @param changes 바꾸고 싶은 isr 을 받을 곳 */
    Replica(int nodeId, ReplicationConfig config, ClusterImage.TopicInfo topic, ClusterImage.Partition assigned,
            PartitionLog log, Supplier<ClusterImage> cluster, Consumer<IsrChange> changes) {
        this.nodeId = nodeId;
        this.config = config;
        this.topic = topic.name();
        id = new Id(topic.id(), assigned.index());
        this.log = log;
        this.cluster = cluster;
        this.changes = changes;
        take(assigned);
    }

    private static long now() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
    }

    public PartitionLog log() {
        return log;
    }

    Id id() {
        return id;
    }

    String topic() {
        return topic;
    }

    public synchronized boolean leading() {
        return leading;
    }

    /** 그때의 리더가 지금도 그대로인지 */
    public synchronized boolean leads(int leaderEpoch) {
        return leading && assigned.leaderEpoch() == leaderEpoch;
    }

    /** 따라갈 브로커 - 자신이 리더거나 맡은 브로커가 없으면 -1 */
    synchronized int leader() {
        return leading ? ClusterImage.NO_LEADER : assigned.leader();
    }

    /** 컨트롤러가 정한 새 모습 - 이미 아는 것보다 옛것이면 무시 */
    public void assign(ClusterImage.Partition next) {
        synchronized (this) {
            if (next.epoch() <= assigned.epoch()) {
                return;
            }
            take(next);
        }
        changed();
    }

    /** 토픽이 지워짐 - 더는 쓰지도 가져오지도 않고, 기다리던 쪽은 모두 깨움 (Partition.delete) */
    void delete() {
        synchronized (this) {
            deleted = true;
            take(new ClusterImage.Partition(assigned.index(), assigned.replicas(), assigned.isr(),
                    ClusterImage.NO_LEADER, assigned.leaderEpoch() + 1, assigned.epoch() + 1));
        }
        changed();
    }

    public synchronized boolean deleted() {
        return deleted;
    }

    private synchronized void take(ClusterImage.Partition next) {
        boolean newTerm = assigned == null || next.leaderEpoch() != assigned.leaderEpoch();
        assigned = next;
        pending = null;
        leading = next.leader() == nodeId;
        if (!leading) {
            followers.clear();
            return;
        }
        if (newTerm) {
            followers.clear();
            leaderSince = log.endOffset();
            beginTerm(next.leaderEpoch());
        }
        followers.keySet().retainAll(next.replicas());
        for (int id : next.replicas()) {
            if (id != nodeId) {
                // isr 에 있던 사본에게는 따라올 시간을 줌
                followers.computeIfAbsent(id, same -> Follower.started(next.isr().contains(id) ? now() : NEVER));
            }
        }
        advance();
    }

    // ── 리더 ─────────────────────────────────────────────

    /** 이 리더의 메시지가 시작하는 자리 - 여기부터 뒤가 다른 사본은 옛 리더가 확정하지 못한 것 */
    private void beginTerm(int leaderEpoch) {
        try {
            log.beginEpoch(leaderEpoch);
        } catch (IOException e) {
            System.err.printf("[aqua-kafka] %s 리더 교체 기록 실패: %s%n", log, e);
        }
    }

    private int minIsr() {
        return Math.min(config.minIsr(), assigned.replicas().size());
    }

    /**
     * @param all 모든 사본에 저장하기로 한 쓰기 - isr 이 모자라면 받지 않음
     * @throws BatchRejected 저장하지 않은 이유
     */
    public PartitionLog.Appended append(RecordBatch batch, boolean all) throws IOException {
        PartitionLog.Appended appended;
        synchronized (this) {
            if (!leading) {
                throw new BatchRejected(ErrorCode.NOT_LEADER_OR_FOLLOWER, log + " 의 리더가 아님");
            }
            if (all && assigned.isr().size() < minIsr()) {
                throw new BatchRejected(ErrorCode.NOT_ENOUGH_REPLICAS, log + " 의 isr " + assigned.isr());
            }
            appended = log.append(batch, assigned.leaderEpoch());
            advance();
        }
        changed();
        return appended;
    }

    /** next 앞까지 모든 사본에 저장됐는지 (checkEnoughReplicasReachOffset) */
    public synchronized Progress progress(long next) {
        if (!leading) {
            return deleted ? Progress.TOPIC_DELETED : Progress.LEADER_CHANGED;
        }
        if (log.highWatermark() < next) {
            return Progress.WAITING;
        }
        return maximalIsr().size() < minIsr() ? Progress.TOO_FEW_REPLICAS : Progress.DONE;
    }

    /** 확정된 자리가 앞 리더 때보다 뒤처졌을 수 있어, 소비자에게 끝을 알려 주기에는 이른 때 */
    public synchronized boolean settling() {
        return leading && log.highWatermark() < leaderSince;
    }

    /**
     * 팔로워가 offset 부터 가져감 - 그 앞까지는 저장했다는 뜻 (updateFollowerFetchState)
     *
     * @param leaderEpoch 가져간 쪽이 아는 리더 교체 횟수
     * @param leaderEnd   가져갈 때 이 로그의 끝
     */
    public void fetched(int broker, long brokerEpoch, int leaderEpoch, long offset, long leaderEnd) {
        Optional<IsrChange> change;
        boolean advanced;
        synchronized (this) {
            Follower before = followers.get(broker);
            // 껐다 켜기 전이나 리더가 바뀌기 전에 보낸 요청이 늦게 온 것이면 무시
            if (!leading || before == null || brokerEpoch < before.brokerEpoch
                    || leaderEpoch != assigned.leaderEpoch()) {
                return;
            }
            Follower after = before.fetched(offset, brokerEpoch, now(), leaderEnd);
            followers.put(broker, after);
            change = expand(broker, after);
            advanced = after.endOffset != before.endOffset && advance();
        }
        change.ifPresent(changes);
        if (advanced) {
            changed();
        }
    }

    /** 컨트롤러가 isr 로 받아 줄 브로커 - 켜져 있고, 껐다 켠 뒤의 것이 맞음 */
    private boolean eligible(int broker, long brokerEpoch) {
        return cluster.get().member(broker).filter(ClusterImage.Member::active)
                .filter(member -> member.epoch() == brokerEpoch).isPresent();
    }

    private Set<Integer> maximalIsr() {
        return pending == null ? Set.copyOf(assigned.isr()) : pending.maximal();
    }

    /** 확정된 데까지 따라잡은 사본을 isr 로 (maybeExpandIsr) */
    private Optional<IsrChange> expand(int broker, Follower follower) {
        if (pending != null || assigned.isr().contains(broker) || !eligible(broker, follower.brokerEpoch)
                || follower.endOffset < Math.max(log.highWatermark(), leaderSince)) {
            return Optional.empty();
        }
        Set<Integer> isr = new HashSet<>(assigned.isr());
        isr.add(broker);
        return Optional.of(propose(isr, isr));
    }

    /** 뒤처진 사본을 isr 에서 뺌 - 확정이 그 사본을 기다리며 멈추지 않게 (maybeShrinkIsr) */
    void dropLagging() {
        IsrChange change;
        synchronized (this) {
            if (!leading || pending != null) {
                return;
            }
            long now = now();
            Set<Integer> isr = new HashSet<>(assigned.isr());
            isr.removeIf(id -> id != nodeId
                    && !followers.get(id).caughtUp(log.endOffset(), now, config.lagTimeMax()));
            if (isr.size() == assigned.isr().size()) {
                return;
            }
            change = propose(isr, Set.copyOf(assigned.isr()));
        }
        changes.accept(change);
    }

    private IsrChange propose(Set<Integer> isr, Set<Integer> maximal) {
        // 순서는 배치한 순서대로
        List<IsrChange.Broker> brokers = assigned.replicas().stream().filter(isr::contains)
                .map(id -> new IsrChange.Broker(id, id == nodeId ? UNKNOWN : followers.get(id).brokerEpoch)).toList();
        pending = new IsrChange(this, assigned.leaderEpoch(), assigned.epoch(), brokers, Set.copyOf(maximal));
        return pending;
    }

    /** 아직 답을 기다리는 부탁인지 - 그 사이에 컨트롤러가 새 모습을 알렸으면 false */
    synchronized boolean waiting(IsrChange change) {
        return pending == change;
    }

    /** @param answer 컨트롤러가 받아들인 뒤의 파티션 */
    void accepted(IsrChange change, Struct answer) {
        synchronized (this) {
            if (pending != change || answer.int32(LEADER_EPOCH) != assigned.leaderEpoch()
                    || answer.int32(PARTITION_EPOCH) < assigned.epoch()) {
                return;
            }
            pending = null;
            assigned = new ClusterImage.Partition(assigned.index(), assigned.replicas(),
                    List.copyOf(answer.int32s(ISR)), assigned.leader(), assigned.leaderEpoch(),
                    answer.int32(PARTITION_EPOCH));
            advance();
        }
        changed();
    }

    /**
     * 컨트롤러의 거절 (handleAlterPartitionError)
     *
     * @return 다시 부탁해야 하면 true
     */
    synchronized boolean refused(IsrChange change, ErrorCode error) {
        if (pending != change) {
            return false;
        }
        return switch (error) {
            case INELIGIBLE_REPLICA -> {
                // 확실히 안 바뀜 - 다음에 가져갈 때 다시 판단
                pending = null;
                yield false;
            }
            // 컨트롤러가 더 새것을 앎 - 앞서 보낸 부탁이 받아들여졌을 수도 있어, 새 모습을 받을 때까지 넓은 쪽으로
            case UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_ID, FENCED_LEADER_EPOCH, INVALID_UPDATE_VERSION,
                 INVALID_REQUEST -> false;
            default -> true;
        };
    }

    /**
     * 확정된 자리를 isr 이 모두 가진 데까지 - 곧 isr 에 들어올 사본도 기다림 (maybeIncrementLeaderHW)
     *
     * @return 앞으로 나아갔으면 true
     */
    private boolean advance() {
        if (assigned.isr().size() < minIsr()) {
            return false;
        }
        Set<Integer> isr = maximalIsr();
        long now = now();
        long end = log.endOffset();
        long next = end;
        for (Map.Entry<Integer, Follower> entry : followers.entrySet()) {
            Follower follower = entry.getValue();
            if (follower.endOffset < next && (isr.contains(entry.getKey())
                    || follower.caughtUp(end, now, config.lagTimeMax())
                    && eligible(entry.getKey(), follower.brokerEpoch))) {
                next = follower.endOffset;
            }
        }
        return next > log.highWatermark() && log.highWatermark(next);
    }

    // ── 팔로워 ───────────────────────────────────────────

    /** 이어서 가져올 자리 - 따라갈 브로커가 아니면 없음 */
    synchronized Optional<Next> next(int leader) {
        return leading || assigned.leader() != leader ? Optional.empty() : Optional.of(next());
    }

    private Next next() {
        return new Next(assigned.leaderEpoch(), log.endOffset(), log.lastEpoch());
    }

    /** 그 사이에 리더가 바뀌었으면 옛 리더의 것 */
    private boolean outdated(Next from) {
        return leading || !next().equals(from);
    }

    /**
     * 리더에게서 받은 것을 그대로 저장
     *
     * @param highWatermark 리더의 확정된 자리
     */
    synchronized void copy(Next from, ByteBuffer records, long highWatermark) throws IOException {
        if (!outdated(from)) {
            log.appendCopied(records, from.leaderEpoch);
            log.highWatermark(highWatermark);
        }
    }

    /**
     * 옛 리더에게서 받았거나 리더일 때 썼지만 확정되지 못한 끝을 잘라 냄 - 새 리더에는 없음
     *
     * @param leader 새 리더와 같을 수 있는 끝
     * @return 바뀐 것이 있으면 true
     */
    boolean truncate(Next from, PartitionLog.EpochEnd leader) throws IOException {
        return replace(from, "리더에 없는 끝을 버림", () -> log.truncateTo(log.commonEnd(leader)));
    }

    /** 리더보다 앞서 있던 끝을 잘라 냄 */
    boolean truncate(Next from, long offset) throws IOException {
        return replace(from, "리더보다 앞선 끝을 버림", () -> log.truncateTo(offset));
    }

    /** 이어 붙일 메시지가 리더에서 이미 지워짐 - 남은 첫 메시지부터 새로 */
    boolean restart(Next from, long offset) throws IOException {
        return replace(from, "리더에서 이미 지워진 자리라 새로 시작", () -> log.restartAt(offset));
    }

    private interface Work {
        void run() throws IOException;
    }

    private synchronized boolean replace(Next from, String reason, Work work) throws IOException {
        if (outdated(from)) {
            return true;
        }
        work.run();
        Next after = next();
        if (after.offset != from.offset) {
            System.out.printf("[aqua-kafka] %s %s · 끝 %d → %d%n", log, reason, from.offset, after.offset);
        }
        return !after.equals(from);
    }

    // ── 기다리는 쪽 ──────────────────────────────────────

    /** 메시지가 저장되거나 확정되거나 리더가 바뀔 때마다 호출 - 바꾼 스레드에서, 락 없이 */
    public void watch(Runnable watcher) {
        watchers.add(watcher);
    }

    public void unwatch(Runnable watcher) {
        watchers.remove(watcher);
    }

    private void changed() {
        watchers.forEach(Runnable::run);
    }

    /** 토픽-파티션 */
    @Override
    public String toString() {
        return log.toString();
    }
}
