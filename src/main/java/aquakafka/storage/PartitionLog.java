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
    /** 사본을 기다리지 않는 로그 - 저장하는 대로 보임 */
    private static final long EVERYTHING = Long.MAX_VALUE;

    /**
     * 저장이 끝난 자리
     *
     * @param offset   다음 메시지가 받을 오프셋
     * @param segment  쓰고 있는 파일의 첫 오프셋
     * @param position 그 파일에서의 위치
     */
    private record End(long offset, long segment, int position) {
    }

    /**
     * @param nextOffset    저장한 배치의 다음 자리
     * @param logAppendTime 중복이면 처음 저장한 배치의 시각, 아니면 -1
     */
    public record Appended(long baseOffset, long nextOffset, long logAppendTime) {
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
     * @param startOffset   읽은 시점의 처음
     * @param highWatermark 읽은 시점에 소비자에게 보이던 데까지
     * @param endOffset     읽은 시점의 끝
     */
    public record Slice(ByteBuffer records, Position position, long startOffset, long highWatermark,
                        long endOffset) {
    }

    /** @param leaderEpoch 그 메시지를 받은 리더의 교체 횟수 */
    public record TimestampOffset(long timestamp, long offset, int leaderEpoch) {
    }

    /** @param offset 그 횟수의 메시지가 끝나는 자리 - 모르는 횟수면 둘 다 -1 */
    public record EpochEnd(int epoch, long offset) {

        static final EpochEnd UNKNOWN = new EpochEnd(-1, -1);

        public boolean known() {
            return epoch >= 0;
        }
    }

    private final Path directory;
    private final LogConfig config;
    private final ScheduledExecutorService background;
    private final ProducerStates producers = new ProducerStates();
    private final LeaderEpochs epochs;
    /** 첫 오프셋 → 파일 - 첫 메시지 전에는 비어 있고 폴더도 없음 */
    private final NavigableMap<Long, Segment> segments = new ConcurrentSkipListMap<>();
    /** 이름만 바꾸고 아직 안 지운 파일 */
    private final Set<Segment> retired = ConcurrentHashMap.newKeySet();
    private volatile long startOffset;
    private volatile End end = new End(0, 0, 0);
    /** 이 앞까지는 디스크에 있음 - 갑자기 꺼져도 다시 검사하지 않음 */
    private volatile long recoveryPoint;
    /** 이 앞까지만 소비자에게 보임 */
    private volatile long highWatermark = EVERYTHING;
    /** 끝을 잘라 낸 횟수 - 디스크에 쓰는 사이에 잘렸는지 확인용 */
    private int truncations;
    private boolean closed;

    private PartitionLog(Path directory, LogConfig config, ScheduledExecutorService background) {
        this.directory = directory;
        this.config = config;
        this.background = background;
        epochs = new LeaderEpochs(directory);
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
        long endOffset = loader().load(trusted);
        if (!segments.isEmpty()) {
            Segment last = segments.lastEntry().getValue();
            startOffset = segments.firstKey();
            end = new End(endOffset, last.baseOffset(), last.size());
            recoveryPoint = Math.min(trusted, endOffset);
        }
    }

    private LogLoader loader() {
        return new LogLoader(directory, config, segments, producers, epochs);
    }

    private void warn(String format, Object... args) {
        System.err.printf("[aqua-kafka] %s %s%n", this, format.formatted(args));
    }

    /**
     * @param batch 요청에서 꺼낸 그대로 - 바꾸지 않음
     * @throws BatchRejected 저장하지 않은 이유
     */
    public Appended append(RecordBatch batch, int leaderEpoch) throws IOException {
        return write(BatchValidator.validate(batch), leaderEpoch);
    }

    /** 브로커가 만든 배치 - 클라이언트가 보낸 것에 하는 검사 없이 */
    public Appended appendOwn(RecordBatch batch, int leaderEpoch) throws IOException {
        return write(batch, leaderEpoch);
    }

    /**
     * 리더에게서 받은 배치들을 그대로 - 오프셋과 리더 교체 횟수도 리더가 적은 대로 (appendAsFollower)
     *
     * @param records 끝의 배치는 잘려 있을 수 있음 - 온전한 것까지만
     * @throws BatchRejected 깨진 배치
     */
    public void appendCopied(ByteBuffer records) throws IOException {
        ByteBuffer in = records.duplicate();
        for (RecordBatch batch = RecordBatch.next(in); batch != null; batch = RecordBatch.next(in)) {
            if (!batch.intact()) {
                throw new BatchRejected(ErrorCode.CORRUPT_MESSAGE, "Record is corrupt");
            }
            writeCopied(batch);
        }
    }

    private synchronized void writeCopied(RecordBatch batch) throws IOException {
        checkOpen();
        if (batch.baseOffset() != end.offset) {
            throw new IOException("이어지지 않는 오프셋 " + batch.baseOffset() + " - 끝은 " + end.offset);
        }
        Segment active = activeFor(batch);
        epochs.assign(batch.leaderEpoch(), batch.baseOffset());
        store(batch, active);
    }

    private void store(RecordBatch batch, Segment active) throws IOException {
        active.append(batch);
        producers.add(batch);
        // 여기부터 읽기에 보임
        end = new End(batch.lastOffset() + 1, active.baseOffset(), active.size());
    }

    private void checkOpen() throws IOException {
        if (closed) {
            throw new IOException("닫힌 로그");
        }
    }

    private synchronized Appended write(RecordBatch batch, int leaderEpoch) throws IOException {
        checkOpen();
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
                return new Appended(duplicate.baseOffset(), duplicate.baseOffset() + batch.lastOffsetDelta() + 1,
                        duplicate.maxTimestamp());
            }
            producers.check(batch);
        }
        batch.place(end.offset, leaderEpoch);
        epochs.assign(leaderEpoch, end.offset);
        store(batch, active);
        return new Appended(batch.baseOffset(), end.offset, -1);
    }

    private Segment activeFor(RecordBatch batch) throws IOException {
        if (segments.isEmpty()) {
            return startAt(end.offset);
        }
        Segment active = segments.lastEntry().getValue();
        return active.full(batch, end.offset + batch.lastOffsetDelta(), config) ? roll(active) : active;
    }

    private Segment startAt(long offset) throws IOException {
        Segment first = Segment.create(directory, offset, config.indexIntervalBytes());
        segments.put(offset, first);
        startOffset = offset;
        end = new End(offset, offset, 0);
        return first;
    }

    /**
     * 리더와 어긋난 끝을 잘라 냄 - 배치 중간이면 그 배치의 처음부터 (UnifiedLog.truncateTo)
     *
     * @return 실제로 잘랐으면 true
     */
    public synchronized boolean truncateTo(long offset) throws IOException {
        checkOpen();
        if (offset >= end.offset || segments.isEmpty()) {
            return false;
        }
        if (offset < startOffset) {
            restartAt(offset);
            return true;
        }
        truncations++;
        NavigableMap<Long, Segment> dropped = segments.tailMap(offset, segments.firstKey() != offset);
        for (Segment segment : dropped.values()) {
            segment.destroy();
        }
        dropped.clear();
        Segment last = segments.lastEntry().getValue();
        long next = last.truncate(offset);
        end = new End(next, last.baseOffset(), last.size());
        recoveryPoint = Math.min(recoveryPoint, next);
        lowerHighWatermark(next);
        epochs.truncateFromEnd(next);
        producers.forgetAfter(directory, next);
        loader().restoreProducers(next);
        return true;
    }

    /** 전부 지우고 offset 부터 다시 - 리더에 남은 메시지보다 뒤처졌을 때 (truncateFullyAndStartAt) */
    public synchronized void restartAt(long offset) throws IOException {
        checkOpen();
        truncations++;
        for (Segment segment : segments.values()) {
            segment.destroy();
        }
        segments.clear();
        recoveryPoint = Math.min(recoveryPoint, offset);
        lowerHighWatermark(offset);
        startAt(offset);
        epochs.clear();
        producers.forgetAfter(directory, -1);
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

    /** 지금까지의 메시지를 디스크로 */
    public void flush() throws IOException {
        flush(end.offset);
    }

    /** offset 앞까지 디스크로 - 쓰기를 막지 않게 락 없이 */
    private void flush(long offset) throws IOException {
        int before;
        synchronized (this) {
            before = truncations;
            if (offset <= recoveryPoint) {
                return;
            }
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
        synchronized (this) {
            if (truncations == before) {
                recoveryPoint = Math.max(recoveryPoint, offset);
            }
        }
    }

    /**
     * 보관 기준을 넘긴 파일을 오래된 것부터 삭제 - 크기 다음 시간 (UnifiedLog.deleteOldSegments)
     *
     * @return 지운 파일 수
     */
    public synchronized int deleteOld(long now) throws IOException {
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

    /** 메시지가 있고 모두 소비자에게 보이는 파일 - 비는 것은 새로 넘어간 마지막 파일뿐 */
    private List<Segment> written() {
        long visible = highWatermark();
        return segments.values().stream().filter(segment -> segment.size() > 0).takeWhile(segment -> {
            Long next = segments.higherKey(segment.baseOffset());
            return (next == null ? end.offset : next) <= visible;
        }).toList();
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
        epochs.truncateFromStart(startOffset);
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

    /** 모든 사본에 있어 소비자에게 보이는 데까지 */
    public long highWatermark() {
        return visible(end);
    }

    private long visible(End end) {
        return Math.max(startOffset, Math.min(highWatermark, end.offset));
    }

    /** @return 앞으로 나아갔으면 true */
    public synchronized boolean highWatermark(long offset) {
        long before = highWatermark();
        highWatermark = Math.min(offset, end.offset);
        return highWatermark() > before;
    }

    /** 잘라 낸 자리에 새로 쓴 메시지가 확인 없이 보이지 않게 */
    private void lowerHighWatermark(long offset) {
        if (highWatermark != EVERYTHING) {
            highWatermark = Math.min(highWatermark, offset);
        }
    }

    /** 마지막 메시지의 리더 교체 횟수 - 없으면 -1 */
    public int lastEpoch() {
        return epochs.latest();
    }

    /** offset 에 있는 메시지의 리더 교체 횟수 - 모르면 -1 */
    public int epochAt(long offset) {
        return epochs.at(offset);
    }

    /** 메시지가 없어도 리더가 된 자리를 남김 */
    public void beginEpoch(int epoch) throws IOException {
        epochs.assign(epoch, end.offset);
    }

    /** epoch 이하의 가장 큰 횟수와 그 끝 - 여기까지는 리더와 같은 메시지 */
    public EpochEnd endOf(int epoch) {
        return epochs.endOf(epoch, end.offset);
    }

    /** 끝까지 - 소비자에게 아직 안 보이는 것도 */
    public Slice read(long offset, int maxBytes, boolean atLeastOne) throws IOException {
        return read(offset, maxBytes, atLeastOne, false);
    }

    /**
     * offset 이 들어 있는 배치부터 그 파일 끝까지 - 크기 상한에서 잘려 마지막 배치가 모자랄 수 있음
     *
     * @param atLeastOne  첫 배치가 상한보다 커도 온전히
     * @param visibleOnly 소비자에게 보이는 데까지만
     * @return offset 이 범위 밖이면 null
     */
    public Slice read(long offset, int maxBytes, boolean atLeastOne, boolean visibleOnly) throws IOException {
        End end = this.end;
        long start = startOffset;
        if (offset < start || offset > end.offset) {
            return null;
        }
        long visible = visible(end);
        End last = visibleOnly ? endAt(visible, end) : end;
        if (last == null) {
            return null;
        }
        if (offset >= last.offset) {
            End from = endAt(offset, end);
            return from == null ? null : new Slice(EMPTY, new Position(offset, from.segment, from.position), start,
                    visible, end.offset);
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
                return new Slice(EMPTY, position, start, visible, end.offset);
            }
            int limit = segment.baseOffset() == last.segment ? last.position : segment.size();
            int size = Math.min(limit - first.position(), Math.max(maxBytes, first.size()));
            return new Slice(segment.read(first.position(), size), position, start, visible, end.offset);
        }
        // 확인한 사이에 지워진 파일
        return null;
    }

    /** offset 앞까지만 있다고 볼 때의 끝 - 그 사이에 지워진 자리면 null */
    private End endAt(long offset, End end) throws IOException {
        if (offset >= end.offset) {
            return end;
        }
        for (Map.Entry<Long, Segment> entry = segments.floorEntry(offset); entry != null;
             entry = segments.higherEntry(entry.getKey())) {
            Segment.Found found = entry.getValue().find(offset);
            if (found != null) {
                return new End(offset, entry.getKey(), found.position());
            }
        }
        return null;
    }

    /**
     * position 부터 지금 끝까지의 바이트 수
     *
     * @param visibleOnly 소비자에게 보이는 데까지만
     * @return 그 뒤에 새 파일로 넘어갔거나 잘려 나갔으면 -1
     */
    public long bytesAfter(Position position, boolean visibleOnly) throws IOException {
        End end = this.end;
        End last = visibleOnly ? endAt(visible(end), end) : end;
        if (last == null || end.offset < position.offset) {
            return -1;
        }
        if (last.offset <= position.offset) {
            return 0;
        }
        return last.segment == position.segment ? last.position - position.bytes : -1;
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
