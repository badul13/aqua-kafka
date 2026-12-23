package aquakafka.storage;

import aquakafka.util.BackgroundTimer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 데이터 폴더의 파티션 로그 전부 - 열고 닫기, 오래된 파일 삭제, 디스크에 쓴 자리 기록 (LogManager)
 * 뒤에서 하는 일은 전부 스레드 하나로
 */
public final class LogManager implements AutoCloseable {

    /** 정상 종료의 표시 - 기동하면서 지우므로 갑자기 꺼지면 남지 않음 */
    private static final String CLEAN_SHUTDOWN = ".kafka_cleanshutdown";
    private static final String RECOVERY_POINTS = "recovery-point-offset-checkpoint";
    private static final int CHECKPOINT_VERSION = 0;

    /** log.initial.task.delay.ms, log.flush.offset.checkpoint.interval.ms, producer.id.expiration.check.interval.ms */
    private static final long INITIAL_DELAY_MILLIS = 30_000;
    private static final long CHECKPOINT_MILLIS = 60_000;
    private static final long EXPIRATION_CHECK_MILLIS = 600_000;
    private static final long STOP_SECONDS = 10;

    private interface Work {
        void run(PartitionLog log) throws IOException;
    }

    private final Path directory;
    private final LogConfig config;
    private final boolean cleanShutdown;
    private final Map<String, Long> recoveryPoints;
    private final Queue<PartitionLog> logs = new ConcurrentLinkedQueue<>();
    private final ScheduledExecutorService background;

    public LogManager(Path directory, LogConfig config) throws IOException {
        this.directory = directory;
        this.config = config;
        recoveryPoints = readRecoveryPoints();
        cleanShutdown = Files.deleteIfExists(directory.resolve(CLEAN_SHUTDOWN));
        // 종료 뒤에 버려진 일은 닫을 때 처리
        background = BackgroundTimer.create("log-background");
        every(config.retentionCheckMillis(), () -> each("오래된 파일 삭제", this::deleteOld));
        every(CHECKPOINT_MILLIS, this::checkpoint);
        every(EXPIRATION_CHECK_MILLIS, () -> each("프로듀서 정리",
                log -> log.removeExpiredProducers(System.currentTimeMillis())));
    }

    private void every(long millis, Runnable task) {
        background.scheduleWithFixedDelay(task, INITIAL_DELAY_MILLIS, millis, TimeUnit.MILLISECONDS);
    }

    /** 하나가 실패해도 나머지는 마저 - 예외가 새면 다음 차례가 없어짐 */
    private boolean each(String name, Work work) {
        boolean succeeded = true;
        for (PartitionLog log : logs) {
            try {
                work.run(log);
            } catch (IOException | RuntimeException e) {
                succeeded = false;
                System.err.printf("[aqua-kafka] %s %s 실패: %s%n", log, name, e);
            }
        }
        return succeeded;
    }

    private void deleteOld(PartitionLog log) throws IOException {
        int deleted = log.deleteOld(System.currentTimeMillis());
        if (deleted > 0) {
            System.out.printf("[aqua-kafka] %s 오래된 파일 %d개 삭제 · 남은 첫 오프셋 %d%n", log, deleted,
                    log.startOffset());
        }
    }

    /** 뒤에서 하는 일에는 add 한 뒤부터 포함 - 만들기를 검사만 하는 토픽도 열어 보므로 */
    public PartitionLog open(String topic, int partition, LogConfig config) throws IOException {
        String name = topic + "-" + partition;
        return PartitionLog.open(directory.resolve(name), config,
                cleanShutdown ? Long.MAX_VALUE : recoveryPoints.getOrDefault(name, 0L), background);
    }

    /** 컨트롤러의 로그 - 지우지 않고, 열 때마다 전부 다시 검사하므로 뒤에서 하는 일에서 제외 (KafkaMetadataLog) */
    public PartitionLog openMetadata(Path directory) throws IOException {
        return PartitionLog.open(directory, config.keepingAll(config.segmentBytes()), 0, background);
    }

    public void add(PartitionLog log) {
        logs.add(log);
    }

    /** 버전 한 줄, 개수 한 줄, 그다음 "토픽 파티션 오프셋" (CheckpointFile) - 못 읽으면 전부 다시 검사 */
    private Map<String, Long> readRecoveryPoints() throws IOException {
        Path file = directory.resolve(RECOVERY_POINTS);
        if (!Files.exists(file)) {
            return Map.of();
        }
        Map<String, Long> points = new HashMap<>();
        try {
            for (String line : Files.readAllLines(file).stream().skip(2).toList()) {
                String[] words = line.split(" ");
                points.put(words[0] + "-" + words[1], Long.parseLong(words[2]));
            }
            return points;
        } catch (RuntimeException e) {
            System.err.printf("[aqua-kafka] %s 해석 실패 - 메시지 전부 다시 검사: %s%n", file, e);
            return Map.of();
        }
    }

    private void checkpoint() {
        try {
            writeRecoveryPoints();
        } catch (IOException | RuntimeException e) {
            System.err.println("[aqua-kafka] 디스크에 쓴 자리 기록 실패: " + e);
        }
    }

    private void writeRecoveryPoints() throws IOException {
        StringBuilder out = new StringBuilder();
        int count = 0;
        for (PartitionLog log : logs) {
            String name = log.toString();
            int dash = name.lastIndexOf('-');
            out.append(name, 0, dash).append(' ').append(name, dash + 1, name.length()).append(' ')
                    .append(log.recoveryPoint()).append('\n');
            count++;
        }
        out.insert(0, CHECKPOINT_VERSION + "\n" + count + "\n");
        Disk.replace(directory.resolve(RECOVERY_POINTS), out.toString().getBytes(StandardCharsets.UTF_8));
    }

    /** 전부 디스크까지 쓰고 닫았을 때만 정상 종료로 표시 */
    @Override
    public void close() {
        background.shutdown();
        try {
            boolean stopped = background.awaitTermination(STOP_SECONDS, TimeUnit.SECONDS);
            if (each("닫기", PartitionLog::close) && stopped) {
                writeRecoveryPoints();
                Disk.replace(directory.resolve(CLEAN_SHUTDOWN), new byte[0]);
            }
        } catch (IOException e) {
            System.err.println("[aqua-kafka] 정상 종료 표시 실패 (다음 기동 때 다시 검사): " + e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
