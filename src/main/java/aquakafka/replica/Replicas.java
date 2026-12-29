package aquakafka.replica;

import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.ControllerClient;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.storage.PartitionLog;
import aquakafka.util.BackgroundTimer;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** 이 브로커가 가진 사본 전부 - 리더인 것은 뒤처진 사본을 살피고, 나머지는 리더에게서 가져옴 (ReplicaManager) */
public final class Replicas implements AutoCloseable {

    private final int nodeId;
    private final ReplicationConfig config;
    private final LongSupplier brokerEpoch;
    private final IsrChanges changes;
    private final Queue<Replica> all = new ConcurrentLinkedQueue<>();
    private final ScheduledExecutorService timer;
    private volatile ClusterImage cluster = ClusterImage.EMPTY;
    /** 리더 → 거기서 가져오는 스레드 */
    private final Map<Integer, Fetcher> fetchers = new HashMap<>();
    private boolean closed;

    /**
     * @param brokerEpoch 이 브로커의 등록 번호
     * @param controller  isr 을 바꿔 달라고 부탁할 때 쓰는 접속
     */
    public Replicas(ClusterConfig config, LongSupplier brokerEpoch, ControllerClient controller) {
        nodeId = config.nodeId();
        this.config = config.replication();
        this.brokerEpoch = brokerEpoch;
        timer = BackgroundTimer.create("isr-check");
        changes = new IsrChanges(nodeId, brokerEpoch, controller, timer);
        long period = Math.max(1, this.config.lagTimeMax() / 2);
        timer.scheduleWithFixedDelay(() -> all.forEach(this::dropLagging), period, period, TimeUnit.MILLISECONDS);
    }

    /** 하나가 실패해도 나머지는 마저 - 예외가 새면 다음 차례가 없어짐 */
    private void dropLagging(Replica replica) {
        try {
            replica.dropLagging();
        } catch (RuntimeException e) {
            System.err.printf("[aqua-kafka] %s 사본 확인 실패: %s%n", replica, e);
        }
    }

    /** 새로 맡은 사본 */
    public Replica add(ClusterImage.TopicInfo topic, ClusterImage.Partition assigned, PartitionLog log) {
        Replica replica = new Replica(nodeId, config, topic, assigned, log, () -> cluster, changes::submit);
        all.add(replica);
        return replica;
    }

    /** 지워진 토픽의 사본 - 가져오던 스레드에서는 다음 follow 때 빠짐 */
    public void delete(Collection<Replica> unwanted) {
        all.removeAll(Set.copyOf(unwanted));
        unwanted.forEach(Replica::delete);
    }

    /** 사본들의 배치가 바뀌기 전에 - 어느 브로커가 켜져 있는지 */
    public void update(ClusterImage next) {
        cluster = next;
    }

    /** 사본들의 배치가 바뀐 뒤에 - 리더마다 스레드 하나씩 */
    public synchronized void follow() {
        if (closed) {
            return;
        }
        Map<ClusterImage.Member, List<Replica>> byLeader = new HashMap<>();
        for (Replica replica : all) {
            cluster.member(replica.leader()).filter(ClusterImage.Member::alive).ifPresent(leader ->
                    byLeader.computeIfAbsent(leader, same -> new ArrayList<>()).add(replica));
        }
        fetchers.values().removeIf(fetcher -> {
            boolean gone = byLeader.keySet().stream().noneMatch(fetcher::serves);
            if (gone) {
                fetcher.close();
            }
            return gone;
        });
        byLeader.forEach((leader, replicas) -> fetchers.computeIfAbsent(leader.id(), same ->
                new Fetcher(nodeId, config, brokerEpoch, leader)).assign(replicas));
    }

    @Override
    public synchronized void close() {
        closed = true;
        timer.shutdownNow();
        fetchers.values().forEach(Fetcher::close);
        fetchers.clear();
    }
}
