package aquakafka.storage;

import aquakafka.protocol.Uuids;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * 재시작해도 남아야 하는 것 - 클러스터 번호, 토픽, 나눠 준 프로듀서 번호
 * 한 줄이 한 건, 끝에 이어 붙이기만 - Kafka 의 __cluster_metadata 로그 자리
 */
public final class MetadataLog implements AutoCloseable {

    /** 한 번에 예약하는 프로듀서 번호 수 (ProducerIdsBlock.PRODUCER_ID_BLOCK_SIZE) */
    private static final int PRODUCER_ID_BLOCK = 1000;

    public record TopicEntry(String name, UUID id, int partitions, long createdAt) {
    }

    private final Path directory;
    private final Path file;
    private final FileChannel lock;
    private final List<TopicEntry> topics = new ArrayList<>();
    private String clusterId;
    private long nextProducerId;
    /** 여기부터는 예약하지 않은 번호 */
    private long producerIdLimit;

    private MetadataLog(Path directory, FileChannel lock) {
        this.directory = directory;
        this.file = directory.resolve("metadata");
        this.lock = lock;
    }

    /** @throws IOException 폴더를 못 쓰거나 다른 브로커가 쓰는 중 */
    public static MetadataLog open(Path directory) throws IOException {
        Files.createDirectories(directory);
        FileChannel lock = FileChannel.open(directory.resolve(".lock"), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        try {
            if (!acquire(lock)) {
                throw new IOException("다른 브로커가 사용 중");
            }
            MetadataLog log = new MetadataLog(directory, lock);
            log.load();
            return log;
        } catch (IOException | RuntimeException e) {
            lock.close();
            throw e;
        }
    }

    /** 잠금은 채널을 닫을 때까지 */
    private static boolean acquire(FileChannel channel) throws IOException {
        try {
            return channel.tryLock() != null;
        } catch (OverlappingFileLockException e) {
            return false;
        }
    }

    private void load() throws IOException {
        if (Files.exists(file)) {
            String text = Files.readString(file);
            int complete = text.lastIndexOf('\n') + 1;
            if (complete < text.length()) {
                // 쓰다가 꺼진 마지막 줄
                text = text.substring(0, complete);
                Files.writeString(file, text);
            }
            text.lines().forEach(this::replay);
        }
        if (clusterId == null) {
            clusterId = Uuids.text(Uuids.random());
            write("cluster " + clusterId);
        }
        nextProducerId = producerIdLimit;
    }

    private void replay(String line) {
        String[] words = line.split(" ");
        switch (words[0]) {
            case "cluster" -> clusterId = words[1];
            case "topic" -> topics.add(new TopicEntry(words[1], UUID.fromString(words[2]),
                    Integer.parseInt(words[3]), Long.parseLong(words[4])));
            case "producer-ids" -> producerIdLimit = Long.parseLong(words[1]);
            default -> throw new IllegalStateException(file + " 에 모르는 줄: " + line);
        }
    }

    private void write(String line) throws IOException {
        Files.write(file, (line + "\n").getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE,
                StandardOpenOption.APPEND, StandardOpenOption.SYNC);
    }

    public Path directory() {
        return directory;
    }

    /** 대소문자만 다른 폴더를 같은 폴더로 보는지 - 윈도우·macOS */
    public boolean ignoresCase() {
        return Files.exists(directory.resolve(".LOCK"));
    }

    public String clusterId() {
        return clusterId;
    }

    /** 열 때 남아 있던 토픽 - 만든 순서 */
    public List<TopicEntry> topics() {
        return List.copyOf(topics);
    }

    public synchronized void addTopic(TopicEntry topic) throws IOException {
        write("topic " + topic.name() + " " + topic.id() + " " + topic.partitions() + " " + topic.createdAt());
    }

    /** 재시작해도 겹치지 않게 묶음으로 예약 - 겹치면 새 프로듀서의 메시지가 중복으로 버려짐 */
    public synchronized long nextProducerId() throws IOException {
        if (nextProducerId == producerIdLimit) {
            write("producer-ids " + (producerIdLimit + PRODUCER_ID_BLOCK));
            producerIdLimit += PRODUCER_ID_BLOCK;
        }
        return nextProducerId++;
    }

    @Override
    public void close() throws IOException {
        lock.close();
    }
}
