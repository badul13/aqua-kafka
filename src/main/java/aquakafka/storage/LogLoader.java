package aquakafka.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

/** 기동할 때 파티션 폴더 하나를 읽어 들임 - 갑자기 꺼져 깨진 끝은 잘라 냄 (LogLoader) */
final class LogLoader {

    private final Path directory;
    private final LogConfig config;
    private final NavigableMap<Long, Segment> segments;
    private final ProducerStates producers;
    private final LeaderEpochs epochs;

    /**
     * @param segments  읽은 파일을 담을 곳 - 실패해도 그때까지 연 파일은 담겨 있음
     * @param producers 프로듀서 순번을 되살릴 곳
     * @param epochs    리더 교체 기록을 되살릴 곳
     */
    LogLoader(Path directory, LogConfig config, NavigableMap<Long, Segment> segments, ProducerStates producers,
              LeaderEpochs epochs) {
        this.directory = directory;
        this.config = config;
        this.segments = segments;
        this.producers = producers;
        this.epochs = epochs;
    }

    /**
     * @param recoveryPoint 이 뒤로는 디스크에 다 못 썼을 수 있음
     * @return 다음 메시지가 받을 오프셋 - 파일이 없으면 0
     */
    long load(long recoveryPoint) throws IOException {
        for (long baseOffset : cleanUp()) {
            segments.put(baseOffset, Segment.open(directory, baseOffset, config.indexIntervalBytes()));
        }
        if (segments.isEmpty()) {
            return 0;
        }
        recover(recoveryPoint);
        long endOffset = segments.lastEntry().getValue().findEnd();
        restoreProducers(endOffset);
        restoreEpochs(endOffset);
        return endOffset;
    }

    /**
     * 지우다 만 파일과 짝 없는 색인 제거
     *
     * @return 남은 파일들의 첫 오프셋
     */
    private Set<Long> cleanUp() throws IOException {
        List<String> names;
        try (Stream<Path> files = Files.list(directory)) {
            names = files.map(file -> file.getFileName().toString()).toList();
        }
        Set<Long> baseOffsets = new TreeSet<>();
        for (String name : names) {
            if (name.endsWith(Segment.LOG)) {
                baseOffsets.add(Segment.offsetOf(name));
            }
        }
        for (String name : names) {
            boolean orphan = Segment.SUFFIXES.stream().anyMatch(name::endsWith)
                    && !baseOffsets.contains(Segment.offsetOf(name));
            if (orphan || name.endsWith(Segment.DELETED)) {
                Files.delete(directory.resolve(name));
            }
        }
        return baseOffsets;
    }

    /** 디스크에 다 썼는지 모르는 파일과 깨진 파일만 처음부터 다시 읽음 */
    private void recover(long recoveryPoint) throws IOException {
        for (Segment segment : List.copyOf(segments.values())) {
            Long next = segments.higherKey(segment.baseOffset());
            boolean flushed = next == null ? recoveryPoint == Long.MAX_VALUE : next <= recoveryPoint;
            boolean broken = segment.damaged() || next == null && segment.findEnd() < 0;
            if (flushed && !broken) {
                continue;
            }
            int removed = segment.recover();
            if (removed > 0) {
                warn("%s 끝의 깨진 %,d바이트 제거", Segment.fileName(segment.baseOffset(), Segment.LOG), removed);
            }
            if (!flushed && next != null && segment.findEnd() != next) {
                dropAfter(segment);
                return;
            }
        }
    }

    /** 앞이 끊긴 메시지 - 이어 붙일 수 없음 */
    private void dropAfter(Segment last) throws IOException {
        NavigableMap<Long, Segment> rest = segments.tailMap(last.baseOffset(), false);
        warn("깨진 곳 뒤로 이어진 파일 %d개 제거", rest.size());
        for (Segment segment : rest.values()) {
            segment.destroy();
        }
        rest.clear();
    }

    /** 스냅샷에서 시작해 그 뒤의 메시지까지 반영 (UnifiedLog.rebuildProducerState) */
    void restoreProducers(long endOffset) throws IOException {
        long from = producers.load(directory, segments.keySet(), segments.firstKey(), endOffset,
                System.currentTimeMillis());
        if (from < endOffset) {
            for (Segment segment : segments.tailMap(segments.floorKey(from), true).values()) {
                segment.headers(from, producers::add);
            }
        }
        producers.save(directory, endOffset);
    }

    /** 저장된 것이 없으면 배치마다 적힌 횟수로 */
    private void restoreEpochs(long endOffset) throws IOException {
        if (epochs.load()) {
            epochs.truncateFromEnd(endOffset);
            epochs.truncateFromStart(segments.firstKey());
            return;
        }
        IOException[] failure = {null};
        for (Segment segment : segments.values()) {
            segment.headers(segment.baseOffset(), batch -> {
                try {
                    epochs.assign(batch.leaderEpoch(), batch.baseOffset());
                } catch (IOException e) {
                    failure[0] = e;
                }
            });
        }
        if (failure[0] != null) {
            throw failure[0];
        }
    }

    private void warn(String format, Object... args) {
        System.err.printf("[aqua-kafka] %s %s%n", directory.getFileName(), format.formatted(args));
    }
}
