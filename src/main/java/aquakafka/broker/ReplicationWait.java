package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.replica.Replica;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** acks=all 인 쓰기가 모든 사본에 저장될 때까지 기다림 (DelayedProduce) */
final class ReplicationWait {

    /**
     * @param next   여기 앞까지 저장되면 끝
     * @param result 실패하면 오류를 적을 응답
     */
    private record Write(Replica replica, long next, Struct result) {
    }

    private final List<Write> pending = new ArrayList<>();
    private final CompletableFuture<Void> done = new CompletableFuture<>();

    /** 이미 저장됐으면 바로 끝 */
    void add(Replica replica, long next, Struct result) {
        Write write = new Write(replica, next, result);
        if (!settled(write)) {
            pending.add(write);
        }
    }

    /** @return 더 기다릴 것이 없으면 true */
    private static boolean settled(Write write) {
        Replica.Progress progress = write.replica.progress(write.next);
        switch (progress) {
            case WAITING, DONE -> {
            }
            case TOO_FEW_REPLICAS -> write.result.error(ErrorCode.NOT_ENOUGH_REPLICAS_AFTER_APPEND);
            case LEADER_CHANGED -> write.result.error(ErrorCode.NOT_LEADER_OR_FOLLOWER);
            case TOPIC_DELETED -> write.result.error(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        return progress != Replica.Progress.WAITING;
    }

    boolean isEmpty() {
        return pending.isEmpty();
    }

    /** @return 전부 저장되거나 timeout 이 지나면 끝남 */
    CompletableFuture<Void> start(int timeout) {
        List<Replica> replicas = pending.stream().map(Write::replica).toList();
        Runnable check = this::check;
        replicas.forEach(replica -> replica.watch(check));
        check();
        return done.completeOnTimeout(null, timeout, TimeUnit.MILLISECONDS).whenComplete((all, e) -> {
            replicas.forEach(replica -> replica.unwatch(check));
            expire();
        });
    }

    private void check() {
        boolean all;
        synchronized (this) {
            pending.removeIf(ReplicationWait::settled);
            all = pending.isEmpty();
        }
        if (all) {
            done.complete(null);
        }
    }

    private synchronized void expire() {
        pending.forEach(write -> write.result.error(ErrorCode.REQUEST_TIMED_OUT));
        pending.clear();
    }
}
