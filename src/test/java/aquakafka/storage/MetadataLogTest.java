package aquakafka.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataLogTest {

    @TempDir
    private Path data;

    @Test
    void 재시작해도_클러스터와_토픽은_그대로() throws IOException {
        MetadataLog.TopicEntry topic = new MetadataLog.TopicEntry("orders", UUID.randomUUID(), 3, 123);
        String cluster;
        try (MetadataLog log = MetadataLog.open(data)) {
            cluster = log.clusterId();
            log.addTopic(topic);
        }
        try (MetadataLog log = MetadataLog.open(data)) {
            assertEquals(cluster, log.clusterId());
            assertEquals(List.of(topic), log.topics());
        }
    }

    @Test
    void 쓰다_만_마지막_줄은_버림() throws IOException {
        MetadataLog.TopicEntry topic = new MetadataLog.TopicEntry("orders", UUID.randomUUID(), 3, 123);
        try (MetadataLog log = MetadataLog.open(data)) {
            log.addTopic(topic);
        }
        Files.writeString(data.resolve("metadata"), "topic half", StandardOpenOption.APPEND);
        MetadataLog.TopicEntry next = new MetadataLog.TopicEntry("logs", UUID.randomUUID(), 1, 124);
        try (MetadataLog log = MetadataLog.open(data)) {
            assertEquals(List.of(topic), log.topics());
            log.addTopic(next);
        }
        try (MetadataLog log = MetadataLog.open(data)) {
            assertEquals(List.of(topic, next), log.topics());
        }
    }

    @Test
    void 재시작해도_프로듀서_번호는_겹치지_않음() throws IOException {
        long last = -1;
        for (int start = 0; start < 3; start++) {
            try (MetadataLog log = MetadataLog.open(data)) {
                for (int i = 0; i < 1500; i++) {
                    long id = log.nextProducerId();
                    assertTrue(id > last, id + " 다음은 " + last + " 보다 커야 함");
                    last = id;
                }
            }
        }
    }

    @Test
    void 같은_폴더를_둘이_쓰지_않음() throws IOException {
        try (MetadataLog first = MetadataLog.open(data)) {
            assertThrows(IOException.class, () -> MetadataLog.open(data));
        }
        MetadataLog.open(data).close();
    }
}
