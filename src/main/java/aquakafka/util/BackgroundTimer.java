package aquakafka.util;

import java.util.concurrent.ScheduledThreadPoolExecutor;

/** 뒤에서 정해진 시각에 일하는 스레드 하나 */
public final class BackgroundTimer {

    private BackgroundTimer() {
    }

    /**
     * 프로세스 종료를 막지 않고, 닫은 뒤에 들어온 일은 버림
     *
     * @param name 스레드 이름
     */
    public static ScheduledThreadPoolExecutor create(String name) {
        ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, name);
            thread.setDaemon(true);
            return thread;
        }, new ScheduledThreadPoolExecutor.DiscardPolicy());
        timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        // 하트비트처럼 금방 취소되는 일이 제시각까지 쌓이지 않게
        timer.setRemoveOnCancelPolicy(true);
        return timer;
    }
}
