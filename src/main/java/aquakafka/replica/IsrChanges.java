package aquakafka.replica;

import aquakafka.cluster.ControllerClient;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** 바뀐 isr 을 컨트롤러에게 - 한 번에 한 요청, 답을 기다리는 동안 쌓인 것은 다음 요청에 모아서 (AlterPartitionManager) */
final class IsrChanges {

    private static final int TIMEOUT = 30_000;
    private static final int RETRY_MILLIS = 50;

    private final int nodeId;
    private final LongSupplier brokerEpoch;
    private final ControllerClient controller;
    private final ScheduledExecutorService timer;
    private final Map<Replica, IsrChange> waiting = new LinkedHashMap<>();
    private boolean sending;

    IsrChanges(int nodeId, LongSupplier brokerEpoch, ControllerClient controller, ScheduledExecutorService timer) {
        this.nodeId = nodeId;
        this.brokerEpoch = brokerEpoch;
        this.controller = controller;
        this.timer = timer;
    }

    void submit(IsrChange change) {
        synchronized (this) {
            waiting.put(change.replica(), change);
            if (sending) {
                return;
            }
            sending = true;
        }
        send();
    }

    private void send() {
        Map<Replica.Id, IsrChange> batch = new LinkedHashMap<>();
        synchronized (this) {
            for (IsrChange change : waiting.values()) {
                if (change.replica().waiting(change)) {
                    batch.put(change.replica().id(), change);
                }
            }
            waiting.clear();
            if (batch.isEmpty()) {
                sending = false;
                return;
            }
        }
        controller.send(Api.ALTER_PARTITION, request(batch), TIMEOUT).whenComplete((answer, e) -> {
            boolean answered = e == null && answer.int16("ErrorCode") == 0;
            List<IsrChange> again = answered ? handle(batch, answer) : List.copyOf(batch.values());
            synchronized (this) {
                // 그 사이에 새로 부탁한 것이 있으면 그쪽을
                again.forEach(change -> waiting.putIfAbsent(change.replica(), change));
            }
            if (again.isEmpty()) {
                send();
            } else {
                timer.schedule(this::send, RETRY_MILLIS, TimeUnit.MILLISECONDS);
            }
        });
    }

    private Struct request(Map<Replica.Id, IsrChange> batch) {
        Map<UUID, List<Struct>> topics = new LinkedHashMap<>();
        batch.forEach((key, change) -> topics.computeIfAbsent(key.topic(), same -> new ArrayList<>()).add(new Struct()
                .set("PartitionIndex", key.partition()).set("LeaderEpoch", change.leaderEpoch())
                .set("NewIsrWithEpochs", change.isr().stream().map(one -> new Struct().set("BrokerId", one.id())
                        .set("BrokerEpoch", one.epoch())).toList())
                .set("LeaderRecoveryState", (byte) 0).set("PartitionEpoch", change.partitionEpoch())));
        return new Struct().set("BrokerId", nodeId).set("BrokerEpoch", brokerEpoch.getAsLong())
                .set("Topics", topics.entrySet().stream().map(topic -> new Struct().set("TopicId", topic.getKey())
                        .set("Partitions", topic.getValue())).toList());
    }

    /** @return 다시 부탁할 것 */
    private static List<IsrChange> handle(Map<Replica.Id, IsrChange> batch, Struct answer) {
        List<IsrChange> again = new ArrayList<>();
        Map<String, Integer> done = new HashMap<>();
        for (Struct topic : answer.structs("Topics")) {
            for (Struct result : topic.structs("Partitions")) {
                IsrChange change = batch.get(new Replica.Id(topic.uuid("TopicId"),
                        result.int32("PartitionIndex")));
                int error = result.int16("ErrorCode");
                if (error == 0) {
                    change.replica().accepted(change, result);
                    done.merge(change.shrinks() ? "뒤처진 사본 제외" : "따라잡은 사본 합류", 1, Integer::sum);
                } else if (change.replica().refused(change, ErrorCode.of(error))) {
                    again.add(change);
                }
            }
        }
        done.forEach((what, count) -> System.out.printf("[aqua-kafka] %s · 파티션 %d개%n", what, count));
        return again;
    }
}
