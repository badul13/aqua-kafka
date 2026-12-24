package aquakafka.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataFolderTest {

    @TempDir
    private Path data;

    @Test
    void 다시_열어도_같은_클러스터() throws IOException {
        String cluster;
        UUID directory;
        try (DataFolder folder = DataFolder.open(data, 1, null)) {
            cluster = folder.clusterId();
            directory = folder.directoryId();
        }
        try (DataFolder folder = DataFolder.open(data, 1, null)) {
            assertEquals(cluster, folder.clusterId());
            assertEquals(directory, folder.directoryId());
        }
    }

    @Test
    void 다른_브로커나_다른_클러스터의_폴더는_거절() throws IOException {
        DataFolder.open(data, 1, "mine").close();
        assertThrows(IOException.class, () -> DataFolder.open(data, 2, "mine"));
        assertThrows(IOException.class, () -> DataFolder.open(data, 1, "other"));
        DataFolder.open(data, 1, "mine").close();
    }

    @Test
    void 같은_폴더를_둘이_쓰지_않음() throws IOException {
        try (DataFolder first = DataFolder.open(data, 1, null)) {
            assertThrows(IOException.class, () -> DataFolder.open(data, 1, null));
        }
        DataFolder.open(data, 1, null).close();
    }

    @Test
    void 옛_토픽_목록은_온전한_줄까지만_옮김() throws IOException {
        UUID id = UUID.randomUUID();
        Files.writeString(data.resolve("metadata"),
                "cluster old\ntopic orders " + id + " 3 123\nproducer-ids 2000\ntopic half");
        try (DataFolder folder = DataFolder.open(data, 1, null)) {
            assertEquals("old", folder.clusterId());
            assertEquals(new DataFolder.OldMetadata(List.of(new DataFolder.OldTopic("orders", id, 3, 123)), 2000),
                    folder.old().orElseThrow());
            folder.dropOld();
        }
        try (DataFolder folder = DataFolder.open(data, 1, null)) {
            assertEquals("old", folder.clusterId());
            assertTrue(folder.old().isEmpty());
        }
    }
}
