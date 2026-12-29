package aquakafka.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** 더는 쓰지 않는 파티션 폴더 - 이름부터 바꿔 같은 이름으로 다시 만든 토픽과 겹치지 않게 (LogManager.asyncDelete) */
final class RetiredFolders {

    private static final String DELETE = "-delete";
    private static final String STRAY = "-stray";
    private static final Pattern DELETED = Pattern.compile(".+-\\d+\\.[0-9a-f]{32}" + DELETE);
    /** 파일 시스템이 받는 이름의 길이 */
    private static final int MAX_NAME = 255;

    private final Path root;
    private final ScheduledExecutorService background;
    private final long delayMillis;

    /** @param delayMillis 지우기로 한 폴더를 실제로 지울 때까지 */
    RetiredFolders(Path root, ScheduledExecutorService background, long delayMillis) {
        this.root = root;
        this.background = background;
        this.delayMillis = delayMillis;
    }

    /** 지난번에 지우다 만 것 */
    void resume() throws IOException {
        try (Stream<Path> files = Files.list(root)) {
            files.filter(folder -> DELETED.matcher(folder.getFileName().toString()).matches()).forEach(this::schedule);
        }
    }

    /** 안의 파일은 모두 닫은 뒤에 - 실제로는 나중에 지움 */
    void delete(Path folder) {
        try {
            schedule(rename(folder, DELETE));
        } catch (IOException e) {
            // 윈도우 - 백신처럼 다른 프로그램이 안의 파일을 연 동안에는 이름을 못 바꿈
            destroy(folder);
        }
    }

    /** 지워도 되는지 모르는 폴더 - 이름만 바꿔 남김 */
    void setAside(Path folder) throws IOException {
        Path kept = rename(folder, STRAY);
        System.out.printf("[aqua-kafka] %s 지금 토픽의 폴더가 아님 · %s 로 남김%n", folder.getFileName(),
                kept.getFileName());
    }

    /** 토픽-파티션.무작위-delete - 길면 토픽 이름을 줄임 (UnifiedLog.logDirNameWithSuffixCappedLength) */
    private static Path rename(Path folder, String suffix) throws IOException {
        String name = folder.getFileName().toString();
        int dash = name.lastIndexOf('-');
        String rest = name.substring(dash) + "." + UUID.randomUUID().toString().replace("-", "") + suffix;
        String topic = name.substring(0, Math.min(dash, MAX_NAME - rest.length()));
        Path renamed = Files.move(folder, folder.resolveSibling(topic + rest), StandardCopyOption.ATOMIC_MOVE);
        Disk.forceDirectory(folder.toAbsolutePath().getParent());
        return renamed;
    }

    private void schedule(Path folder) {
        background.schedule(() -> destroy(folder), delayMillis, TimeUnit.MILLISECONDS);
    }

    private static void destroy(Path folder) {
        try {
            for (Path file : filesIn(folder)) {
                Files.delete(file);
            }
            Files.delete(folder);
        } catch (IOException e) {
            System.err.printf("[aqua-kafka] %s 삭제 실패: %s%n", folder.getFileName(), e);
        }
    }

    /** 토픽 번호는 맨 뒤 - 지우다 실패해도 누구의 폴더인지 남게 */
    private static List<Path> filesIn(Path folder) throws IOException {
        try (Stream<Path> files = Files.list(folder)) {
            return files.sorted(Comparator.comparing(file -> file.endsWith(TopicIdFile.NAME))).toList();
        }
    }
}
