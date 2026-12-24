package aquakafka.group;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 시간이 되면 할 일 - 같은 자리에 다시 걸면 앞의 것은 취소 (CoordinatorTimer)
 * 걸기와 취소는 그룹의 락을 잡은 채로, 실행은 locked 에게 넘김
 */
final class Timers {

    enum Kind {
        HEARTBEAT, JOIN, SYNC, EXPIRY, COMMIT
    }

    /** @param member 그룹 전체의 일이면 빈 문자열 */
    record Key(Kind kind, String group, String member) {
    }

    private final class Timer implements Runnable {

        private final Key key;
        private final Runnable work;
        private ScheduledFuture<?> future;

        private Timer(Key key, Runnable work) {
            this.key = key;
            this.work = work;
        }

        /** 락을 기다리는 사이에 취소되거나 바뀌었으면 하지 않음 */
        @Override
        public void run() {
            locked.execute(() -> {
                if (!timers.remove(key, this)) {
                    return;
                }
                try {
                    work.run();
                } catch (RuntimeException e) {
                    System.err.printf("[aqua-kafka] %s 처리 실패: %s%n", key, e);
                }
            });
        }
    }

    private final ScheduledExecutorService scheduler;
    private final Executor locked;
    private final Map<Key, Timer> timers = new HashMap<>();

    /** @param locked 그룹의 락 안에서 바로 실행 */
    Timers(ScheduledExecutorService scheduler, Executor locked) {
        this.scheduler = scheduler;
        this.locked = locked;
    }

    void start(Key key, long millis, Runnable work) {
        cancel(key);
        Timer timer = new Timer(key, work);
        timers.put(key, timer);
        timer.future = scheduler.schedule(timer, millis, TimeUnit.MILLISECONDS);
    }

    void cancel(Key key) {
        Timer timer = timers.remove(key);
        if (timer != null) {
            timer.future.cancel(false);
        }
    }

    void cancelAll() {
        timers.values().forEach(timer -> timer.future.cancel(false));
        timers.clear();
    }
}
