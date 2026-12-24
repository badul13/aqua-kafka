package aquakafka.storage;

import aquakafka.protocol.Uuids;

import java.io.IOException;
import java.io.StringReader;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;

/** 브로커 하나의 데이터 폴더 - 한 번에 한 브로커만, 어느 클러스터의 몇 번인지 meta.properties 에 (MetaProperties) */
public final class DataFolder implements AutoCloseable {

    private static final String META = "meta.properties";
    /** 토픽 목록을 혼자 저장하던 때의 파일 */
    private static final String OLD = "metadata";

    public record OldTopic(String name, UUID id, int partitions, long createdAt) {
    }

    /** @param producerIdLimit 여기부터는 나눠 주지 않은 프로듀서 번호 */
    public record OldMetadata(List<OldTopic> topics, long producerIdLimit) {
    }

    private final Path directory;
    private final FileChannel lock;
    private String clusterId;
    private UUID directoryId;
    private OldMetadata old;

    private DataFolder(Path directory, FileChannel lock) {
        this.directory = directory;
        this.lock = lock;
    }

    /**
     * @param clusterId 이 클러스터여야 함 - null 이면 폴더에 적힌 대로, 새 폴더면 새로 만듦
     * @throws IOException 폴더를 못 쓰거나, 다른 브로커가 쓰는 중이거나, 다른 브로커의 폴더
     */
    public static DataFolder open(Path directory, int nodeId, String clusterId) throws IOException {
        Files.createDirectories(directory);
        FileChannel lock = FileChannel.open(directory.resolve(".lock"), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        try {
            if (!acquire(lock)) {
                throw new IOException("다른 브로커가 사용 중");
            }
            DataFolder folder = new DataFolder(directory, lock);
            folder.load(nodeId, clusterId);
            return folder;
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

    private void load(int nodeId, String wanted) throws IOException {
        readOld();
        Path file = directory.resolve(META);
        if (Files.exists(file)) {
            Properties saved = new Properties();
            saved.load(new StringReader(Files.readString(file)));
            clusterId = saved.getProperty("cluster.id");
            directoryId = Uuids.parse(saved.getProperty("directory.id"));
            if (!saved.getProperty("node.id").equals(Integer.toString(nodeId))) {
                throw new IOException("브로커 " + saved.getProperty("node.id") + " 의 폴더 - --node-id 확인 필요");
            }
        } else {
            clusterId = clusterId != null ? clusterId : wanted != null ? wanted : Uuids.text(Uuids.random());
            directoryId = Uuids.random();
            Disk.replace(file, ("cluster.id=" + clusterId + "\ndirectory.id=" + Uuids.text(directoryId) + "\nnode.id="
                    + nodeId + "\nversion=1\n").getBytes(StandardCharsets.UTF_8));
        }
        if (wanted != null && !wanted.equals(clusterId)) {
            throw new IOException("다른 클러스터(" + clusterId + ")의 폴더");
        }
    }

    /** 한 줄이 한 건 - 쓰다가 꺼진 마지막 줄은 버림 */
    private void readOld() throws IOException {
        Path file = directory.resolve(OLD);
        if (!Files.exists(file)) {
            return;
        }
        String text = Files.readString(file);
        List<OldTopic> topics = new ArrayList<>();
        long producerIdLimit = 0;
        for (String line : text.substring(0, text.lastIndexOf('\n') + 1).lines().toList()) {
            String[] words = line.split(" ");
            switch (words[0]) {
                case "cluster" -> clusterId = words[1];
                case "topic" -> topics.add(new OldTopic(words[1], UUID.fromString(words[2]),
                        Integer.parseInt(words[3]), Long.parseLong(words[4])));
                case "producer-ids" -> producerIdLimit = Long.parseLong(words[1]);
                default -> throw new IOException(file + " 에 모르는 줄: " + line);
            }
        }
        old = new OldMetadata(List.copyOf(topics), producerIdLimit);
    }

    /** 혼자 저장하던 때의 토픽 - 아직 안 옮긴 것이 있을 때만 */
    public Optional<OldMetadata> old() {
        return Optional.ofNullable(old);
    }

    /** 옮긴 뒤 - 다음 기동 때 또 옮기지 않게 */
    public void dropOld() throws IOException {
        Files.deleteIfExists(directory.resolve(OLD));
        old = null;
    }

    public Path directory() {
        return directory;
    }

    public String clusterId() {
        return clusterId;
    }

    public UUID directoryId() {
        return directoryId;
    }

    /** 대소문자만 다른 폴더를 같은 폴더로 보는지 - 윈도우·macOS */
    public boolean ignoresCase() {
        return Files.exists(directory.resolve(".LOCK"));
    }

    @Override
    public void close() throws IOException {
        lock.close();
    }
}
