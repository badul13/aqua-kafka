package aquakafka.storage;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListMap;

/** 로그 하나를 이루는 파일들 - 첫 오프셋 순서, 바꾸는 사이에도 읽을 수 있음 (LogSegments) */
final class Segments implements AutoCloseable {

    /**
     * 배치 하나가 있는 곳
     *
     * @param position 파일에서의 위치
     * @param size     배치의 크기
     */
    record Place(Segment segment, int position, int size) {
    }

    private final NavigableMap<Long, Segment> files = new ConcurrentSkipListMap<>();

    boolean isEmpty() {
        return files.isEmpty();
    }

    int count() {
        return files.size();
    }

    /** 오래된 것부터 */
    Collection<Segment> all() {
        return files.values();
    }

    void add(Segment segment) {
        files.put(segment.baseOffset(), segment);
    }

    void remove(Segment segment) {
        files.remove(segment.baseOffset());
    }

    long firstOffset() {
        return files.firstKey();
    }

    /** 쓰고 있는 파일 */
    Segment last() {
        return files.lastEntry().getValue();
    }

    /** 다음 파일의 첫 오프셋 - 마지막 파일이면 없음 */
    Optional<Long> endOf(Segment segment) {
        return Optional.ofNullable(files.higherKey(segment.baseOffset()));
    }

    /** from 이 든 파일부터 to 앞에서 시작한 파일까지 */
    Collection<Segment> between(long from, long to) {
        Long first = files.floorKey(from);
        return files.headMap(to, false).tailMap(first == null ? 0 : first, true).values();
    }

    /** offset 이 든 파일부터 끝까지 */
    Collection<Segment> since(long offset) {
        return files.tailMap(files.floorKey(offset), true).values();
    }

    /** offset 이 든 배치 - 그 자리가 비어 있으면 그다음 배치 */
    Optional<Place> find(long offset) throws IOException {
        for (Map.Entry<Long, Segment> entry = files.floorEntry(offset); entry != null;
             entry = files.higherEntry(entry.getKey())) {
            Optional<Place> found = entry.getValue().find(offset);
            if (found.isPresent()) {
                return found;
            }
        }
        return Optional.empty();
    }

    /** 시각이 timestamp 이상인 첫 메시지 */
    Optional<PartitionLog.TimestampOffset> firstSince(long timestamp) throws IOException {
        for (Segment segment : files.values()) {
            if (segment.largestTimestamp() >= timestamp) {
                return segment.firstSince(timestamp);
            }
        }
        return Optional.empty();
    }

    /** 가장 늦은 시각의 메시지 - 시각이 같으면 앞의 파일에서 */
    Optional<PartitionLog.TimestampOffset> latest() throws IOException {
        long latest = Long.MIN_VALUE;
        Optional<Segment> found = Optional.empty();
        for (Segment segment : files.values()) {
            if (found.isEmpty() || segment.latest().timestamp() > latest) {
                latest = segment.latest().timestamp();
                found = Optional.of(segment);
            }
        }
        return found.isPresent() ? found.get().latestMessage() : Optional.empty();
    }

    /** offset 이나 그 뒤에서 시작하는 파일을 삭제 - 첫 파일은 남김 */
    void destroyFrom(long offset) throws IOException {
        destroy(files.tailMap(offset, files.firstKey() != offset));
    }

    /** @return 지운 파일 수 */
    int destroyAfter(Segment last) throws IOException {
        return destroy(files.tailMap(last.baseOffset(), false));
    }

    void destroyAll() throws IOException {
        destroy(files);
    }

    private static int destroy(NavigableMap<Long, Segment> dropped) throws IOException {
        int count = dropped.size();
        for (Segment segment : dropped.values()) {
            segment.destroy();
        }
        dropped.clear();
        return count;
    }

    /** 하나가 실패해도 나머지는 마저 */
    @Override
    public void close() throws IOException {
        IOException failure = new IOException("파일 닫기 실패");
        for (Segment segment : List.copyOf(files.values())) {
            try {
                segment.close();
            } catch (IOException e) {
                failure.addSuppressed(e);
            }
        }
        if (failure.getSuppressed().length > 0) {
            throw failure;
        }
    }
}
