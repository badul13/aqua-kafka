package aquakafka.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Stream;

/** 지운 토픽의 폴더 - 이름과 실제로 지우는 때 */
@Timeout(20)
class RetiredFoldersTest {

    private static final long NEVER = 600_000;

    @TempDir
    private Path root;
    private final ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    void close() {
        background.shutdownNow();
    }

    private RetiredFolders retired(long delayMillis) {
        return new RetiredFolders(root, background, delayMillis);
    }

    private Path folder(String name) throws IOException {
        Path folder = Files.createDirectory(root.resolve(name));
        TopicIdFile.claim(folder, new UUID(1, 1));
        Files.writeString(folder.resolve("00000000000000000000.log"), "message");
        return folder;
    }

    private List<String> names() throws IOException {
        try (Stream<Path> files = Files.list(root)) {
            return files.map(file -> file.getFileName().toString()).sorted().toList();
        }
    }

    private void awaitEmpty() throws Exception {
        while (!names().isEmpty()) {
            Thread.sleep(5);
        }
    }

    @Test
    void 이름부터_바꾸고_실제로는_나중에() throws Exception {
        retired(NEVER).delete(folder("a.b-c-12"));
        String renamed = names().getFirst();
        assertTrue(renamed.matches("a\\.b-c-12\\.[0-9a-f]{32}-delete"), renamed);
        assertTrue(Files.exists(root.resolve(renamed).resolve("00000000000000000000.log")));
        retired(0).delete(folder("t-0"));
        while (names().size() > 1) {
            Thread.sleep(5);
        }
        assertEquals(List.of(renamed), names());
    }

    @Test
    void 지우다_만_것만_다음_기동_때_이어서() throws Exception {
        retired(NEVER).delete(folder("t-0"));
        // 이름이 비슷한 토픽
        folder("t-delete-0");
        retired(0).resume();
        while (names().size() > 1) {
            Thread.sleep(5);
        }
        assertEquals(List.of("t-delete-0"), names());
        retired(0).delete(root.resolve("t-delete-0"));
        awaitEmpty();
    }

    @Test
    void 긴_이름은_토픽_쪽을_줄임() throws IOException {
        retired(NEVER).setAside(folder("x".repeat(249) + "-3"));
        String renamed = names().getFirst();
        assertEquals(255, renamed.length());
        assertTrue(renamed.matches("x+-3\\.[0-9a-f]{32}-stray"), renamed);
    }
}
