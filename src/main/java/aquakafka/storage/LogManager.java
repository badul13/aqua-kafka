package aquakafka.storage;

import aquakafka.protocol.Uuids;
import aquakafka.util.BackgroundTimer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.ToLongFunction;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * 데이터 폴더의 파티션 로그 전부 - 열고 닫기, 오래된 파일 삭제, 디스크에 쓴 자리 기록 (LogManager)
 * 뒤에서 하는 일은 전부 스레드 하나로
 */
public final class LogManager implements AutoCloseable {

    /** 정상 종료의 표시 - 기동하면서 지우므로 갑자기 꺼지면 남지 않음 */
    private static final String CLEAN_SHUTDOWN = ".kafka_cleanshutdown";
    private static final String RECOVERY_POINTS = "recovery-point-offset-checkpoint";
    private static final String HIGH_WATERMARKS = "replication-offset-checkpoint";
    private static final int CHECKPOINT_VERSION = 0;
    /** 토픽-파티션 */
    private static final Pattern FOLDER = Pattern.compile(".+-\\d{1,9}");

    /** replica.high.watermark.checkpoint.interval.ms */
    private static final long HIGH_WATERMARK_MILLIS = 5_000;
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
    private final Map<String, Long> highWatermarks;
    /** 마지막으로 쓴 내용 - 그대로면 다시 쓰지 않음 */
    private String savedHighWatermarks = "";
    private final Queue<PartitionLog> logs = new ConcurrentLinkedQueue<>();
    private final ScheduledExecutorService background;
    private final RetiredFolders retired;

    public LogManager(Path directory, LogConfig config) throws IOException {
        this.directory = directory;
        this.config = config;
        recoveryPoints = read(RECOVERY_POINTS, "메시지 전부 다시 검사");
        highWatermarks = read(HIGH_WATERMARKS, "확정된 자리는 처음부터");
        cleanShutdown = Files.deleteIfExists(directory.resolve(CLEAN_SHUTDOWN));
        // 종료 뒤에 버려진 일은 닫을 때 처리
        background = BackgroundTimer.create("log-background");
        retired = new RetiredFolders(directory, background, OldSegments.DELETE_DELAY_MILLIS);
        retired.resume();
        every(config.retentionCheckMillis(), () -> each("오래된 파일 삭제", this::deleteOld));
        every(config.flush().checkMillis(), () -> each("디스크에 쓰기",
                log -> log.flushIfStale(System.currentTimeMillis())));
        every(CHECKPOINT_MILLIS, this::checkpoint);
        background.scheduleAtFixedRate(this::checkpointHighWatermarks, HIGH_WATERMARK_MILLIS,
                HIGH_WATERMARK_MILLIS, TimeUnit.MILLISECONDS);
        every(EXPIRATION_CHECK_MILLIS, () -> each("프로듀서 정리",
                log -> log.removeExpiredProducers(System.currentTimeMillis())));
    }

    /** 앞의 일이 걸린 시간과 상관없이 같은 간격으로 (KafkaScheduler.schedule) */
    private void every(long millis, Runnable task) {
        background.scheduleAtFixedRate(task, INITIAL_DELAY_MILLIS, millis, TimeUnit.MILLISECONDS);
    }

    /** 하나가 실패해도 나머지는 마저 - 예외가 새면 다음 차례가 없어짐 */
    private boolean each(String name, Work work) {
        boolean succeeded = true;
        for (PartitionLog log : logs) {
            try {
                work.run(log);
            } catch (IOException | RuntimeException e) {
                // 그 사이에 토픽이 지워졌으면 실패가 아님
                if (logs.contains(log)) {
                    succeeded = false;
                    System.err.printf("[aqua-kafka] %s %s 실패: %s%n", log, name, e);
                }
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

    /**
     * 꺼져 있던 사이에 지워진 토픽의 폴더 치우기 - 지우지는 않음 (addStrayLog)
     * 토픽 번호를 적지 않던 때의 폴더는 지금 토픽의 것으로 봄
     *
     * @param assigned 토픽 번호와 파티션 - 이 브로커가 맡았으면 true
     */
    public void setAsideStrays(BiPredicate<UUID, Integer> assigned) throws IOException {
        List<Path> folders;
        try (Stream<Path> files = Files.list(directory)) {
            folders = files.filter(folder -> FOLDER.matcher(folder.getFileName().toString()).matches()).toList();
        }
        for (Path folder : folders) {
            String name = folder.getFileName().toString();
            int partition = Integer.parseInt(name.substring(name.lastIndexOf('-') + 1));
            Optional<UUID> topicId = TopicIdFile.read(folder).filter(id -> !id.equals(Uuids.METADATA));
            if (topicId.isPresent() && !assigned.test(topicId.get(), partition)) {
                retired.setAside(folder);
            }
        }
    }

    /** 뒤에서 하는 일에는 add 한 뒤부터 포함 */
    public PartitionLog open(String topic, UUID topicId, int partition, LogConfig config) throws IOException {
        String name = topic + "-" + partition;
        Path folder = directory.resolve(name);
        if (TopicIdFile.read(folder).filter(owner -> !owner.equals(topicId)).isPresent()) {
            // 지운 토픽의 폴더를 못 치운 채 같은 이름으로 다시 만듦
            retired.setAside(folder);
        }
        PartitionLog log = PartitionLog.open(folder, topicId, config,
                cleanShutdown ? Long.MAX_VALUE : recoveryPoints.getOrDefault(name, 0L), background);
        log.highWatermark(highWatermarks.getOrDefault(name, 0L));
        return log;
    }

    /**
     * 컨트롤러의 로그 - 지우지 않고, 열 때마다 전부 다시 검사하므로 뒤에서 하는 일에서 제외 (KafkaMetadataLog)
     * 파일 크기는 토픽의 설정과 따로 - 파티션이 많으면 한 번에 바뀌는 기록도 커서 (metadata.log.segment.bytes)
     */
    public PartitionLog openMetadata(Path directory) throws IOException {
        return PartitionLog.open(directory, Uuids.METADATA, config.keepingAll(LogConfig.DEFAULT.segmentBytes()), 0,
                background);
    }

    public void add(PartitionLog log) {
        logs.add(log);
    }

    /** 지워진 토픽의 로그를 폴더째 (asyncDelete) */
    public void delete(Collection<PartitionLog> unwanted) {
        logs.removeAll(Set.copyOf(unwanted));
        for (PartitionLog log : unwanted) {
            try {
                log.abandon();
            } catch (IOException e) {
                System.err.printf("[aqua-kafka] %s 닫기 실패: %s%n", log, e);
            }
            if (Files.exists(log.directory())) {
                retired.delete(log.directory());
            }
        }
        // 갑자기 꺼져도 같은 이름의 새 토픽이 옛 자리를 이어받지 않게
        checkpoint();
        checkpointHighWatermarks();
    }

    /**
     * 버전 한 줄, 개수 한 줄, 그다음 "토픽 파티션 오프셋" (CheckpointFile)
     *
     * @param otherwise 못 읽었을 때 하는 일
     */
    private Map<String, Long> read(String name, String otherwise) throws IOException {
        Path file = directory.resolve(name);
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
            System.err.printf("[aqua-kafka] %s 해석 실패 - %s: %s%n", file, otherwise, e);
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

    private void checkpointHighWatermarks() {
        try {
            writeHighWatermarks();
        } catch (IOException | RuntimeException e) {
            System.err.println("[aqua-kafka] 확정된 자리 기록 실패: " + e);
        }
    }

    private synchronized void writeRecoveryPoints() throws IOException {
        write(RECOVERY_POINTS, lines(PartitionLog::recoveryPoint));
    }

    private synchronized void writeHighWatermarks() throws IOException {
        String lines = lines(PartitionLog::highWatermark);
        if (!lines.equals(savedHighWatermarks)) {
            write(HIGH_WATERMARKS, lines);
            savedHighWatermarks = lines;
        }
    }

    private void write(String name, String lines) throws IOException {
        Disk.replace(directory.resolve(name), lines.getBytes(StandardCharsets.UTF_8));
    }

    private String lines(ToLongFunction<PartitionLog> offset) {
        StringBuilder out = new StringBuilder();
        int count = 0;
        for (PartitionLog log : logs) {
            String name = log.toString();
            int dash = name.lastIndexOf('-');
            out.append(name, 0, dash).append(' ').append(name, dash + 1, name.length()).append(' ')
                    .append(offset.applyAsLong(log)).append('\n');
            count++;
        }
        return out.insert(0, CHECKPOINT_VERSION + "\n" + count + "\n").toString();
    }

    /** 전부 디스크까지 쓰고 닫았을 때만 정상 종료로 표시 */
    @Override
    public void close() {
        background.shutdown();
        try {
            boolean stopped = background.awaitTermination(STOP_SECONDS, TimeUnit.SECONDS);
            writeHighWatermarks();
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
