package aquakafka.replica;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.network.Peer;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.BatchRejected;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** 리더 하나에게서 맡은 파티션들을 계속 가져오는 스레드 (ReplicaFetcherThread) */
final class Fetcher implements AutoCloseable {

    /** replica.fetch.max.bytes, replica.fetch.response.max.bytes, replica.socket.timeout.ms */
    private static final int PARTITION_BYTES = 1024 * 1024;
    private static final int RESPONSE_BYTES = 10 * 1024 * 1024;
    private static final int SOCKET_TIMEOUT = 30_000;
    private static final long LATEST = -1;
    private static final long EARLIEST = -2;
    private static final int NO_SESSION = -1;
    private static final long STOP_MILLIS = 5000;

    private record Asked(Replica replica, Replica.Next from) {
    }

    private final int nodeId;
    private final ReplicationConfig config;
    private final LongSupplier brokerEpoch;
    private final ClusterImage.Member leader;
    private final Peer peer;
    private final Thread thread;
    /** 파티션 → 다시 가져와도 되는 시각 - 메시지를 받은 것은 맨 뒤로 보내 골고루 */
    private final Map<Replica, Long> partitions = new LinkedHashMap<>();
    private boolean closed;
    private boolean failing;

    Fetcher(int nodeId, ReplicationConfig config, LongSupplier brokerEpoch, ClusterImage.Member leader) {
        this.nodeId = nodeId;
        this.config = config;
        this.brokerEpoch = brokerEpoch;
        this.leader = leader;
        peer = new Peer(leader.host(), leader.port(), "replica-fetcher-" + nodeId);
        thread = new Thread(this::run, "replica-fetcher-" + leader.id());
        thread.setDaemon(true);
        thread.start();
    }

    /** 같은 주소의 같은 브로커인지 */
    boolean serves(ClusterImage.Member member) {
        return leader.id() == member.id() && leader.host().equals(member.host()) && leader.port() == member.port();
    }

    /** 맡을 파티션 전부 - 바뀐 것이 있으면 기다리지 않고 바로 */
    synchronized void assign(Collection<Replica> wanted) {
        partitions.keySet().retainAll(wanted);
        wanted.forEach(replica -> partitions.put(replica, now()));
        notifyAll();
    }

    private static long now() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
    }

    private void run() {
        try {
            for (List<Asked> asked = due(); !asked.isEmpty(); asked = due()) {
                try {
                    handle(asked, peer.send(Api.FETCH, request(asked), config.fetchWait() + SOCKET_TIMEOUT));
                    failing = false;
                } catch (IOException | RuntimeException e) {
                    asked.forEach(one -> postpone(one.replica));
                    report(e);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 끊긴 동안 한 번만 */
    private void report(Exception e) {
        synchronized (this) {
            if (closed || failing) {
                return;
            }
            failing = true;
        }
        System.err.printf("[aqua-kafka] 브로커 %d 에게서 복제 중단 · 될 때까지 다시 시도: %s%n", leader.id(), e);
    }

    /** @return 지금 가져올 것 - 생길 때까지 기다림, 닫혔으면 빈 목록 */
    private synchronized List<Asked> due() throws InterruptedException {
        while (!closed) {
            long now = now();
            long wake = Long.MAX_VALUE;
            List<Asked> due = new ArrayList<>();
            for (Map.Entry<Replica, Long> entry : partitions.entrySet()) {
                Optional<Replica.Next> from = entry.getKey().next(leader.id());
                if (from.isPresent() && entry.getValue() <= now) {
                    due.add(new Asked(entry.getKey(), from.get()));
                } else if (from.isPresent()) {
                    wake = Math.min(wake, entry.getValue());
                }
            }
            if (!due.isEmpty()) {
                return due;
            }
            wait(wake == Long.MAX_VALUE ? 0 : wake - now);
        }
        return List.of();
    }

    private synchronized void postpone(Replica replica) {
        partitions.computeIfPresent(replica, (same, before) -> now() + config.fetchBackoff());
    }

    private synchronized void moveToEnd(Replica replica) {
        Long ready = partitions.remove(replica);
        if (ready != null) {
            partitions.put(replica, ready);
        }
    }

    private Struct request(List<Asked> asked) {
        Map<UUID, List<Struct>> topics = new LinkedHashMap<>();
        for (Asked one : asked) {
            topics.computeIfAbsent(one.replica.id().topic(), same -> new ArrayList<>()).add(new Struct()
                    .set(PARTITION, one.replica.id().partition()).set(CURRENT_LEADER_EPOCH, one.from.leaderEpoch())
                    .set(FETCH_OFFSET, one.from.offset()).set(LAST_FETCHED_EPOCH, one.from.lastEpoch())
                    .set(LOG_START_OFFSET, one.replica.log().startOffset())
                    .set(PARTITION_MAX_BYTES, PARTITION_BYTES));
        }
        return new Struct()
                .set(REPLICA_STATE, new Struct().set(REPLICA_ID, nodeId)
                        .set(REPLICA_EPOCH, brokerEpoch.getAsLong()))
                .set(MAX_WAIT_MS, config.fetchWait()).set(MIN_BYTES, 1).set(MAX_BYTES, RESPONSE_BYTES)
                .set(SESSION_EPOCH, NO_SESSION)
                .set(TOPICS, topics.entrySet().stream().map(topic -> new Struct().set(TOPIC_ID, topic.getKey())
                        .set(PARTITIONS, topic.getValue())).toList());
    }

    private void handle(List<Asked> asked, Struct answer) throws IOException {
        if (answer.int16(ERROR_CODE) != 0) {
            throw new IOException("가져오기 거절 " + ErrorCode.of(answer.int16(ERROR_CODE)));
        }
        Map<Replica.Id, Asked> byId = new HashMap<>();
        asked.forEach(one -> byId.put(one.replica.id(), one));
        for (Struct topic : answer.structs(RESPONSES)) {
            for (Struct result : topic.structs(PARTITIONS)) {
                Asked one = byId.get(new Replica.Id(topic.uuid(TOPIC_ID), result.int32(PARTITION_INDEX)));
                if (one != null && !take(one, result)) {
                    postpone(one.replica);
                }
            }
        }
    }

    /** @return 잠시 쉬었다가 다시 가져와야 하면 false */
    private boolean take(Asked one, Struct result) {
        int error = result.int16(ERROR_CODE);
        try {
            if (error == ErrorCode.OFFSET_OUT_OF_RANGE.code()) {
                return realign(one);
            }
            if (error != 0) {
                // 리더가 바뀌는 중이거나 아직 토픽을 모름
                return false;
            }
            Optional<Struct> diverging = result.struct(DIVERGING_EPOCH);
            if (diverging.isPresent()) {
                return one.replica.truncate(one.from, new PartitionLog.EpochEnd(
                        diverging.get().int32(EPOCH), diverging.get().int64(END_OFFSET)));
            }
            boolean any = result.bytes(RECORDS).hasRemaining();
            one.replica.copy(one.from, result.bytes(RECORDS), result.int64(HIGH_WATERMARK));
            if (any) {
                moveToEnd(one.replica);
            }
            return true;
        } catch (IOException | BatchRejected e) {
            System.err.printf("[aqua-kafka] %s 복제 실패 · 다시 시도: %s%n", one.replica, e);
            return false;
        }
    }

    /**
     * 리더의 범위 밖 - 앞서 있으면 잘라 내고, 너무 뒤처졌으면 리더에 남은 첫 메시지부터 (fetchOffsetAndTruncate)
     *
     * @return 바뀐 것이 있으면 true
     */
    private boolean realign(Asked one) throws IOException {
        long own = one.from.offset();
        long end = offset(one, LATEST);
        if (end < own) {
            return one.replica.truncate(one.from, end);
        }
        long start = offset(one, EARLIEST);
        return start > own && one.replica.restart(one.from, start);
    }

    private long offset(Asked one, long timestamp) throws IOException {
        Struct partition = new Struct().set(PARTITION_INDEX, one.replica.id().partition())
                .set(CURRENT_LEADER_EPOCH, one.from.leaderEpoch()).set(TIMESTAMP, timestamp);
        Struct answer = peer.send(Api.LIST_OFFSETS, new Struct().set(REPLICA_ID, nodeId)
                .set(TOPICS, List.of(new Struct().set(NAME, one.replica.topic())
                        .set(PARTITIONS, List.of(partition)))), SOCKET_TIMEOUT);
        if (answer.firstError() != 0) {
            throw new IOException("리더의 오프셋 조회 실패 " + ErrorCode.of(answer.firstError()));
        }
        return answer.structs(TOPICS).getFirst().structs(PARTITIONS).getFirst().int64(OFFSET);
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            notifyAll();
        }
        peer.close();
        try {
            thread.join(STOP_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
