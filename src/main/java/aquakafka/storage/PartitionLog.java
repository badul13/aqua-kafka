package aquakafka.storage;

import aquakafka.protocol.ErrorCode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 파티션 하나의 메시지 - 배치를 마지막 파일 끝에 이어 붙이고, 차면 새 파일로 (UnifiedLog)
 * 폴더와 파일의 이름·내용은 Kafka 와 같음
 * 쓰기는 한 번에 하나, 읽기는 락 없이 저장이 끝난 데까지만
 */
public final class PartitionLog implements AutoCloseable {

    /** 지우기로 한 파일을 실제로 지울 때까지 - 읽던 요청이 끝날 시간 (file.delete.delay.ms) */
    private static final long DELETE_DELAY_MILLIS = 60_000;
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    /**
     * 저장이 끝난 자리
     *
     * @param offset   다음 메시지가 받을 오프셋
     * @param segment  쓰고 있는 파일의 첫 오프셋
     * @param position 그 파일에서의 위치
     */
    private record End(long offset, long segment, int position) {
    }

    /** @param logAppendTime 중복이면 처음 저장한 배치의 시각, 아니면 -1 */
    public record Appended(long baseOffset, long logAppendTime) {
    }

    /**
     * 읽기 시작한 자리
     *
     * @param segment 파일의 첫 오프셋
     * @param bytes   그 파일에서의 위치
     */
    public record Position(long offset, long segment, int bytes) {
    }

    /**
     * @param startOffset 읽은 시점의 처음
     * @param endOffset   읽은 시점의 끝
     */
    public record Slice(ByteBuffer records, Position position, long startOffset, long endOffset) {
    }

    /** @param leaderEpoch 그 메시지를 받은 리더의 교체 횟수 */
    public record TimestampOffset(long timestamp, long offset, int leaderEpoch) {
    }

    private final Path directory;
    private final LogConfig config;
    private final ScheduledExecutorService background;
    private final ProducerStates producers = new ProducerStates();
    /** 첫 오프셋 → 파일 - 첫 메시지 전에는 비어 있고 폴더도 없음 */
    private final NavigableMap<Long, Segment> segments = new ConcurrentSkipListMap<>();
    /** 이름만 바꾸고 아직 안 지운 파일 */
    private final Set<Segment> retired = ConcurrentHashMap.newKeySet();
    private final Set<Runnable> watchers = ConcurrentHashMap.newKeySet();
    private volatile long startOffset;
    private volatile End end = new End(0, 0, 0);
    /** 이 앞까지는 디스크에 있음 - 갑자기 꺼져도 다시 검사하지 않음 */
    private volatile long recoveryPoint;
    private boolean closed;

    private PartitionLog(Path directory, LogConfig config, ScheduledExecutorService background) {
        this.directory = directory;
        this.config = config;
        this.background = background;
    }

    /**
     * 남아 있는 파일이 있으면 이어서
     *
     * @param recoveryPoint 이 뒤로는 디스크에 다 못 썼을 수 있는 메시지 - 전부 다시 검사해 깨진 끝을 잘라 냄
     *                      정상 종료였으면 Long.MAX_VALUE
     * @param background    디스크에 내려 쓰기와 파일 삭제를 맡을 스레드
     */
    static PartitionLog open(Path directory, LogConfig config, long recoveryPoint,
                             ScheduledExecutorService background) throws IOException {
        PartitionLog log = new PartitionLog(directory, config, background);
        try {
            if (Files.isDirectory(directory)) {
                log.load(recoveryPoint);
            }
            return log;
        } catch (IOException | RuntimeException e) {
            log.closeFiles();
            throw e;
        }
    }

    private void load(long trusted) throws IOException {
        long endOffset = new LogLoader(directory, config, segments, producers).load(trusted);
        if (!segments.isEmpty()) {
            Segment last = segments.lastEntry().getValue();
            startOffset = segments.firstKey();
            end = new End(endOffset, last.baseOffset(), last.size());
            recoveryPoint = Math.min(trusted, endOffset);
        }
    }

    private void warn(String format, Object... args) {
        System.err.printf("[aqua-kafka] %s %s%n", this, format.formatted(args));
    }

    /**
     * @param batch 요청에서 꺼낸 그대로 - 바꾸지 않음
     * @throws BatchRejected 저장하지 않은 이유
     */
    public Appended append(RecordBatch batch, int leaderEpoch) throws IOException {
        Appended appended = write(BatchValidator.validate(batch), leaderEpoch);
        watchers.forEach(Runnable::run);
        return appended;
    }

    private synchronized Appended write(RecordBatch batch, int leaderEpoch) throws IOException {
        if (closed) {
            throw new IOException("닫힌 로그");
        }
        if (batch.size() > config.segmentBytes()) {
            throw new BatchRejected(ErrorCode.RECORD_LIST_TOO_LARGE, "Message batch size is " + batch.size()
                    + " bytes in append to partition " + this + ", which exceeds the maximum configured segment size of "
                    + config.segmentBytes() + ".");
        }
        // 나누기가 중복 검사보다 먼저 (UnifiedLog.append)
        Segment active = activeFor(batch);
        if (batch.hasProducerId()) {
            ProducerStates.Stored duplicate = producers.duplicateOf(batch);
            if (duplicate != null) {
                return new Appended(duplicate.baseOffset(), duplicate.maxTimestamp());
            }
            producers.check(batch);
        }
        batch.place(end.offset, leaderEpoch);
        active.append(batch);
        producers.add(batch);
        // 여기부터 읽기에 보임
        end = new End(batch.lastOffset() + 1, active.baseOffset(), active.size());
        return new Appended(batch.baseOffset(), -1);
    }

    private Segment activeFor(RecordBatch batch) throws IOException {
        if (segments.isEmpty()) {
            Segment first = Segment.create(directory, 0, config.indexIntervalBytes());
            segments.put(0L, first);
            return first;
        }
        Segment active = segments.lastEntry().getValue();
        return active.full(batch, end.offset + batch.lastOffsetDelta(), config) ? roll(active) : active;
    }

    /** 새 파일로 - 다 쓴 파일은 뒤에서 디스크로 */
    private Segment roll(Segment full) throws IOException {
        full.seal();
        producers.save(directory, end.offset);
        Segment next = Segment.create(directory, end.offset, config.indexIntervalBytes());
        segments.put(next.baseOffset(), next);
        end = new End(end.offset, next.baseOffset(), 0);
        background.execute(() -> {
            try {
                flush(next.baseOffset());
            } catch (IOException e) {
                warn("디스크에 쓰기 실패: %s", e);
            }
        });
        return next;
    }

    /** offset 앞까지 디스크로 - 쓰기를 막지 않게 락 없이 */
    private void flush(long offset) throws IOException {
        if (offset <= recoveryPoint) {
            return;
        }
        Long from = segments.floorKey(recoveryPoint);
        for (Segment segment : segments.headMap(offset, false).tailMap(from == null ? 0 : from, true).values()) {
            segment.force();
        }
        Path snapshot = directory.resolve(Segment.fileName(offset, ProducerStates.SNAPSHOT));
        if (Files.exists(snapshot)) {
            Disk.force(snapshot);
        }
        Disk.forceDirectory(directory);
        recoveryPoint = offset;
    }

    /**
     * 보관 기준을 넘긴 파일을 오래된 것부터 삭제 - 크기 다음 시간 (UnifiedLog.deleteOldSegments)
     *
     * @return 지운 파일 수
     */
    synchronized int deleteOld(long now) throws IOException {
        if (closed) {
            return 0;
        }
        return delete(oversized()) + delete(expired(now));
    }

    private List<Segment> oversized() {
        List<Segment> found = new ArrayList<>();
        if (config.retentionBytes() >= 0) {
            long left = segments.values().stream().mapToLong(Segment::size).sum();
            for (Segment segment : written()) {
                left -= segment.size();
                if (left < config.retentionBytes()) {
                    break;
                }
                found.add(segment);
            }
        }
        return found;
    }

    private List<Segment> expired(long now) {
        if (config.retentionMillis() < 0) {
            return List.of();
        }
        return written().stream()
                .takeWhile(segment -> now - segment.largestTimestamp() > config.retentionMillis()).toList();
    }

    /** 메시지가 있는 파일 - 비는 것은 새로 넘어간 마지막 파일뿐 */
    private List<Segment> written() {
        return segments.values().stream().filter(segment -> segment.size() > 0).toList();
    }

    private int delete(List<Segment> old) throws IOException {
        if (old.isEmpty()) {
            return 0;
        }
        if (old.size() == segments.size()) {
            // 다 지워도 다음 오프셋은 이어지게 빈 파일 하나
            roll(old.getLast());
        }
        startOffset = segments.higherKey(old.getLast().baseOffset());
        for (Segment segment : old) {
            segments.remove(segment.baseOffset());
            retired.add(segment);
            background.schedule(() -> destroy(segment), DELETE_DELAY_MILLIS, TimeUnit.MILLISECONDS);
            segment.retire();
            ProducerStates.delete(directory, segment.baseOffset());
        }
        return old.size();
    }

    private void destroy(Segment segment) {
        if (retired.remove(segment)) {
            try {
                segment.destroy();
            } catch (IOException e) {
                warn("지운 파일 정리 실패 (다음 기동 때 다시 시도): %s", e);
            }
        }
    }

    synchronized void removeExpiredProducers(long now) {
        producers.removeExpired(now);
    }

    long recoveryPoint() {
        return recoveryPoint;
    }

    /** 남아 있는 가장 오래된 메시지 */
    public long startOffset() {
        return startOffset;
    }

    public long endOffset() {
        return end.offset;
    }

    /**
     * offset 이 들어 있는 배치부터 그 파일 끝까지 - 크기 상한에서 잘려 마지막 배치가 모자랄 수 있음
     *
     * @param atLeastOne 첫 배치가 상한보다 커도 온전히
     * @return offset 이 범위 밖이면 null
     */
    public Slice read(long offset, int maxBytes, boolean atLeastOne) throws IOException {
        End end = this.end;
        long start = startOffset;
        if (offset < start || offset > end.offset) {
            return null;
        }
        if (offset == end.offset) {
            return new Slice(EMPTY, new Position(offset, end.segment, end.position), start, end.offset);
        }
        for (Map.Entry<Long, Segment> entry = segments.floorEntry(offset); entry != null;
             entry = segments.higherEntry(entry.getKey())) {
            Segment segment = entry.getValue();
            Segment.Found first = segment.find(offset);
            if (first == null) {
                continue;
            }
            Position position = new Position(offset, segment.baseOffset(), first.position());
            if (first.size() > maxBytes && !atLeastOne) {
                return new Slice(EMPTY, position, start, end.offset);
            }
            int limit = segment.baseOffset() == end.segment ? end.position : segment.size();
            int size = Math.min(limit - first.position(), Math.max(maxBytes, first.size()));
            return new Slice(segment.read(first.position(), size), position, start, end.offset);
        }
        // 확인한 사이에 지워진 파일
        return null;
    }

    /** position 부터 지금 끝까지의 바이트 수 - 그 뒤에 새 파일로 넘어갔으면 -1 */
    public long bytesAfter(Position position) {
        End end = this.end;
        if (end.offset == position.offset) {
            return 0;
        }
        return end.segment == position.segment ? end.position - position.bytes : -1;
    }

    /** 시각이 timestamp 이상인 첫 메시지 - 없으면 null */
    public TimestampOffset firstSince(long timestamp) throws IOException {
        for (Segment segment : segments.values()) {
            if (segment.largestTimestamp() >= timestamp) {
                return segment.firstSince(timestamp);
            }
        }
        return null;
    }

    /** 가장 늦은 시각의 메시지 - 비어 있으면 null */
    public TimestampOffset latest() throws IOException {
        Segment latest = null;
        for (Segment segment : segments.values()) {
            if (latest == null || segment.latest().timestamp() > latest.latest().timestamp()) {
                latest = segment;
            }
        }
        return latest == null ? null : latest.latestMessage();
    }

    /** 메시지가 저장될 때마다 호출 - 저장한 스레드에서 */
    public void watch(Runnable watcher) {
        watchers.add(watcher);
    }

    public void unwatch(Runnable watcher) {
        watchers.remove(watcher);
    }

    /** 디스크까지 내려 쓰고 닫기 */
    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (!segments.isEmpty()) {
                segments.lastEntry().getValue().seal();
                producers.save(directory, end.offset);
                flush(end.offset);
            }
        } finally {
            closeFiles();
        }
    }

    private void closeFiles() throws IOException {
        for (Segment segment : List.copyOf(retired)) {
            destroy(segment);
        }
        IOException failure = null;
        for (Segment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                failure = e;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /** 토픽-파티션 */
    @Override
    public String toString() {
        return directory.getFileName().toString();
    }
}
