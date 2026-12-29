package aquakafka.storage;

import aquakafka.protocol.Uuids;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;

/** 파티션 폴더가 어느 토픽의 것인지 - 이름만으로는 지우고 다시 만든 토픽과 구분 불가 (PartitionMetadataFile) */
final class TopicIdFile {

    static final String NAME = "partition.metadata";
    private static final String VERSION = "version: 0";
    private static final String TOPIC_ID = "topic_id: ";

    private TopicIdFile() {
    }

    /** @return 폴더가 없거나 번호를 적지 않던 때의 폴더면 없음 */
    static Optional<UUID> read(Path directory) throws IOException {
        Path file = directory.resolve(NAME);
        if (!Files.exists(file)) {
            return Optional.empty();
        }
        String text = Files.readString(file);
        String id = text.lines().filter(line -> line.startsWith(TOPIC_ID)).findFirst()
                .orElseThrow(() -> new IOException(file + " 에 토픽 번호 없음: " + text));
        return Optional.of(Uuids.parse(id.substring(TOPIC_ID.length())));
    }

    /** 적힌 것이 없을 때만 - 첫 메시지보다 먼저 디스크에 */
    static void claim(Path directory, UUID topicId) throws IOException {
        if (!Files.exists(directory.resolve(NAME))) {
            Files.createDirectories(directory);
            Disk.replace(directory.resolve(NAME),
                    (VERSION + "\n" + TOPIC_ID + Uuids.text(topicId)).getBytes(StandardCharsets.UTF_8));
        }
    }
}
