package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.ControllerClient;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * 이 브로커의 등록과 생존 신고 (BrokerLifecycleManager)
 * 등록 → 등록 기록까지 따라잡기 → 켜진 것으로 표시 → 간격마다 하트비트 → 맡은 것을 넘기고 종료
 */
final class Lifecycle implements AutoCloseable {

    private static final String LISTENER = "PLAINTEXT";
    private static final int UNREGISTERED = -1;
    private static final int RETRY_MILLIS = 100;
    /** 끌 때 컨트롤러가 없으면 이만큼만 기다림 */
    private static final int LEAVE_TIMEOUT = 2000;
    private static final int LEAVE_RETRY_MILLIS = 50;
    /** 리더를 넘길 곳이 없거나 다른 브로커가 답이 없어도 이만큼까지만 */
    private static final int LEAVE_LIMIT = 10_000;

    private final ClusterConfig config;
    private final Broker.Config broker;
    private final UUID directoryId;
    private final ControllerClient controller;
    /** 켤 때마다 다른 번호 */
    private final UUID incarnation = Uuids.random();
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread thread = new Thread(this::run, "broker-lifecycle");

    private long epoch = UNREGISTERED;
    /** 이 브로커의 등록까지 반영된 자리 - 아직이면 -1 */
    private long applied = UNREGISTERED;
    private boolean closed;
    /** 마지막 등록 거절 사유 - 같은 사유는 한 번만 알림 */
    private int refusal;

    Lifecycle(ClusterConfig config, Broker.Config broker, UUID directoryId, ControllerClient controller) {
        this.config = config;
        this.broker = broker;
        this.directoryId = directoryId;
        this.controller = controller;
    }

    void start() {
        thread.start();
    }

    /** 클라이언트의 요청을 받아도 되면 끝남 */
    CompletableFuture<Void> ready() {
        return ready;
    }

    /** 지난번에 켰을 때까지의 옛 기록이면 false - 거기 적힌 대로 움직이면 안 됨 */
    boolean joined(ClusterImage image) {
        return image.member(config.nodeId()).filter(self -> self.incarnation().equals(incarnation)).isPresent();
    }

    /** 이 브로커에 반영을 마친 모습 */
    void published(ClusterImage image, long offset) {
        boolean active = image.alive(config.nodeId());
        synchronized (this) {
            applied = offset;
            notifyAll();
        }
        if (active) {
            ready.complete(null);
        }
    }

    synchronized long epoch() {
        return epoch;
    }

    private void run() {
        try {
            while (true) {
                long pause;
                try {
                    pause = epoch() == UNREGISTERED ? register() : sendHeartbeat();
                } catch (CompletionException e) {
                    pause = RETRY_MILLIS;
                }
                synchronized (this) {
                    if (pause > 0 && !closed) {
                        wait(pause);
                    }
                    // 등록 기록이 반영되기 전에 보내는 하트비트는 소용없음
                    while (!closed && epoch != UNREGISTERED && applied < epoch) {
                        wait();
                    }
                    if (closed) {
                        return;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** @return 다음 차례까지 쉴 시간 */
    private long register() {
        Struct answer = controller.send(Api.BROKER_REGISTRATION, new Struct().set(BROKER_ID, config.nodeId())
                .set(CLUSTER_ID, broker.clusterId()).set(INCARNATION_ID, incarnation)
                .set(LOG_DIRS, List.of(directoryId))
                .set(LISTENERS, List.of(new Struct().set(NAME, LISTENER).set(HOST, broker.host())
                        .set(PORT, broker.port()))), config.sessionTimeout()).join();
        int error = answer.int16(ERROR_CODE);
        if (error != 0) {
            if (error != refusal) {
                refusal = error;
                System.err.printf("[aqua-kafka] 브로커 %d 등록 거절 · 될 때까지 다시 시도: %s%n", config.nodeId(),
                        ErrorCode.of(error));
            }
            return config.heartbeatInterval();
        }
        refusal = 0;
        synchronized (this) {
            epoch = answer.int64(BROKER_EPOCH);
        }
        return 0;
    }

    /** @return 다음 차례까지 쉴 시간 */
    private long sendHeartbeat() {
        Struct answer = controller.send(Api.BROKER_HEARTBEAT, heartbeatRequest(false), config.sessionTimeout())
                .join();
        int error = answer.int16(ERROR_CODE);
        if (error == ErrorCode.STALE_BROKER_EPOCH.code() || error == ErrorCode.BROKER_ID_NOT_REGISTERED.code()) {
            synchronized (this) {
                epoch = UNREGISTERED;
            }
            return 0;
        }
        return error == 0 ? config.heartbeatInterval() : RETRY_MILLIS;
    }

    /** @param leave 이제 끔 */
    private synchronized Struct heartbeatRequest(boolean leave) {
        return new Struct().set(BROKER_ID, config.nodeId()).set(BROKER_EPOCH, epoch)
                .set(CURRENT_METADATA_OFFSET, applied).set(WANT_FENCE, false).set(WANT_SHUT_DOWN, leave);
    }

    /** 끈다고 알리고, 맡은 파티션을 모두 넘길 때까지 기다림 - 쓰고 읽던 쪽이 멈추지 않게 (controlled shutdown) */
    void leave() {
        close();
        try {
            thread.join(LEAVE_TIMEOUT);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LEAVE_LIMIT);
            while (epoch() != UNREGISTERED && !askToLeave()) {
                if (System.nanoTime() > deadline) {
                    System.err.printf("[aqua-kafka] 브로커 %d 맡은 파티션을 다 넘기지 못하고 종료%n", config.nodeId());
                    return;
                }
                Thread.sleep(LEAVE_RETRY_MILLIS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (CompletionException e) {
            // 컨트롤러 없음 - 나중에 뽑히면 세션 시간이 지나 제외
        }
    }

    /** @return 이제 꺼도 되면 true */
    private boolean askToLeave() {
        Struct answer = controller.send(Api.BROKER_HEARTBEAT, heartbeatRequest(true), LEAVE_TIMEOUT).join();
        return answer.int16(ERROR_CODE) != 0 || answer.bool(SHOULD_SHUT_DOWN);
    }

    @Override
    public synchronized void close() {
        closed = true;
        notifyAll();
    }
}
