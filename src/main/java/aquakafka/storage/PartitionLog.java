package aquakafka.storage;

import aquakafka.protocol.ErrorCode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;

/**
 * 파티션 하나의 메시지 - 배치를 마지막 파일 끝에 이어 붙이고, 차면 새 파일로 (UnifiedLog)
 * 폴더와 파일의 이름·내용은 Kafka 와 같음
 * 쓰기는 한 번에 하나, 읽기는 락 없이 저장이 끝난 데까지만
 */
public final class PartitionLog implements AutoCloseable {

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
    private final UUID topicId;
    private final LogConfig config;
    private final ScheduledExecutorService background;
    private final ProducerStates producers = new ProducerStates();
    private final LeaderEpochs epochs;
    /** 첫 메시지 전에는 비어 있고 폴더도 없음 */
    private final Segments segments = new Segments();
    private final OldSegments old;
    private volatile long startOffset;
    private volatile End end = new End(0, 0, 0);
    /** 이 앞까지는 디스크에 있음 - 갑자기 꺼져도 다시 검사하지 않음 */
    private volatile long recoveryPoint;
    private volatile long flushedAt = System.currentTimeMillis();
    /** 이 앞까지만 소비자에게 보임 */
    private volatile long highWatermark = EVERYTHING;
    /** 끝을 잘라 낸 횟수 - 디스크에 쓰는 사이에 잘렸는지 확인용 */
    private int truncations;
    private boolean closed;

    private PartitionLog(Path directory, UUID topicId, LogConfig config, ScheduledExecutorService background) {
        this.directory = directory;
        this.topicId = topicId;
        this.config = config;
        this.background = background;
        epochs = new LeaderEpochs(directory);
        old = new OldSegments(config, segments, background);
    }

    /**
     * 남아 있는 파일이 있으면 이어서
     *
     * @param topicId       폴더에 적어 둘 토픽 번호
     * @param recoveryPoint 이 뒤로는 디스크에 다 못 썼을 수 있는 메시지 - 전부 다시 검사해 깨진 끝을 잘라 냄
     *                      정상 종료였으면 Long.MAX_VALUE
     * @param background    디스크에 내려 쓰기와 파일 삭제를 맡을 스레드
     */
    static PartitionLog open(Path directory, UUID topicId, LogConfig config, long recoveryPoint,
                             ScheduledExecutorService background) throws IOException {
        PartitionLog log = new PartitionLog(directory, topicId, config, background);
        try {
            if (Files.isDirectory(directory)) {
                TopicIdFile.claim(directory, topicId);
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
            Segment last = segments.last();
            startOffset = segments.firstOffset();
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
     * @param records     끝의 배치는 잘려 있을 수 있음 - 온전한 것까지만
     * @param leaderEpoch 지금 따라가는 리더의 교체 횟수 - 읽는 사이에 바뀐 다음 리더의 배치는 제외
     * @throws BatchRejected 깨진 배치
     */
    public void appendCopied(ByteBuffer records, int leaderEpoch) throws IOException {
        for (RecordBatch batch : RecordBatch.all(records.duplicate())) {
            if (batch.leaderEpoch() > leaderEpoch) {
                break;
            }
            if (!batch.intact()) {
                throw new BatchRejected(ErrorCode.CORRUPT_MESSAGE, "Record is corrupt");
            }
            writeCopied(batch);
        }
        flushIfPiled();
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
            Optional<ProducerStates.Stored> duplicate = producers.duplicateOf(batch);
            if (duplicate.isPresent()) {
                long baseOffset = duplicate.get().baseOffset();
                return new Appended(baseOffset, baseOffset + batch.lastOffsetDelta() + 1,
                        duplicate.get().maxTimestamp());
            }
            producers.check(batch);
        }
        batch.place(end.offset, leaderEpoch);
        epochs.assign(leaderEpoch, end.offset);
        store(batch, active);
        flushIfPiled();
        return new Appended(batch.baseOffset(), end.offset, -1);
    }

    private Segment activeFor(RecordBatch batch) throws IOException {
        if (segments.isEmpty()) {
            return startAt(end.offset);
        }
        Segment active = segments.last();
        return active.full(batch, end.offset + batch.lastOffsetDelta(), config) ? roll(active) : active;
    }

    private Segment startAt(long offset) throws IOException {
        TopicIdFile.claim(directory, topicId);
        Segment first = Segment.create(directory, offset, config.indexIntervalBytes());
        segments.add(first);
        startOffset = offset;
        end = new End(offset, offset, 0);
        epochs.save();
        return first;
    }

    /**
     * 읽어 가는 쪽의 끝이 이 로그에 이어지는지 (Partition.readRecords)
     *
     * @param lastEpoch 그쪽 마지막 메시지의 리더 교체 횟수
     * @return 갈라졌을 때만 - 같을 수도 있는 가장 가까운 끝, 모르는 횟수면 known() 이 false
     */
    public Optional<EpochEnd> divergence(int lastEpoch, long offset) {
        EpochEnd own = endOf(lastEpoch);
        return own.epoch == lastEpoch && own.offset >= offset ? Optional.empty() : Optional.of(own);
    }

    /**
     * 리더와 어긋난 끝을 잘라 낼 자리 - 둘 다 아는 횟수의 끝 중 짧은 쪽 (getOffsetTruncationState)
     *
     * @param leader 리더의 divergence
     */
    public long commonEnd(EpochEnd leader) {
        EpochEnd own = endOf(leader.epoch);
        return Math.min(leader.offset, own.known() ? own.offset : end.offset);
    }

    /**
     * 리더와 어긋난 끝을 잘라 냄 - 배치 중간이면 그 배치의 처음부터 (UnifiedLog.truncateTo)
     *
     * @return 실제로 잘랐으면 true
     */
    public synchronized boolean truncateTo(long offset) throws IOException {
        checkOpen();
        if (offset >= end.offset || segments.isEmpty()) {
            // 리더가 됐지만 아무것도 못 쓰고 물러난 횟수 - 남겨 두면 새 리더와 계속 어긋남
            epochs.truncateFromEnd(end.offset);
            return false;
        }
        if (offset < startOffset) {
            restartAt(offset);
            return true;
        }
        truncations++;
        segments.destroyFrom(offset);
        Segment last = segments.last();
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
        segments.destroyAll();
        recoveryPoint = Math.min(recoveryPoint, offset);
        lowerHighWatermark(offset);
        epochs.clear();
        startAt(offset);
        producers.forgetAfter(directory, -1);
    }

    /** 새 파일로 - 다 쓴 파일은 뒤에서 디스크로 */
    private Segment roll(Segment full) throws IOException {
        full.seal();
        producers.save(directory, end.offset);
        Segment next = Segment.create(directory, end.offset, config.indexIntervalBytes());
        segments.add(next);
        end = new End(end.offset, next.baseOffset(), 0);
        background.execute(() -> {
            try {
                ProducerStates.force(directory, next.baseOffset());
                flush(next.baseOffset());
            } catch (IOException e) {
                if (!closed()) {
                    warn("디스크에 쓰기 실패: %s", e);
                }
            }
        });
        return next;
    }

    /** 지금까지의 메시지를 디스크로 */
    public void flush() throws IOException {
        flush(end.offset);
    }

    /** 쌓인 메시지가 기준을 넘었으면 응답하기 전에 디스크로 */
    private synchronized void flushIfPiled() throws IOException {
        if (end.offset - recoveryPoint >= config.flush().messages()) {
            flush();
        }
    }

    /** 마지막으로 내린 뒤 기준 시간이 지났으면 디스크로 */
    void flushIfStale(long now) throws IOException {
        if (now - flushedAt >= config.flush().millis()) {
            flush();
        }
    }

    /** offset 앞까지 디스크로 */
    private void flush(long offset) throws IOException {
        flush(offset, offset);
    }

    /**
     * 쓰기를 막지 않게 락 없이
     *
     * @param offset 이 앞까지는 디스크에 있다고 기록
     * @param until  이 앞에서 시작한 파일까지 내림
     */
    private void flush(long offset, long until) throws IOException {
        int before;
        long from;
        synchronized (this) {
            before = truncations;
            from = recoveryPoint;
        }
        if (until <= from) {
            return;
        }
        Collection<Segment> written = segments.between(from, until);
        for (Segment segment : written) {
            segment.force();
        }
        if (written.stream().anyMatch(segment -> segment.baseOffset() >= from)) {
            // 처음 내리는 파일은 이름까지 (LocalLog.flush)
            Disk.forceDirectory(directory);
        }
        synchronized (this) {
            if (truncations == before && offset > recoveryPoint) {
                recoveryPoint = offset;
                flushedAt = System.currentTimeMillis();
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
        return delete(old.oversized(end.offset, highWatermark()))
                + delete(old.expired(end.offset, highWatermark(), now));
    }

    /** @param unwanted 오래된 것부터 */
    private int delete(List<Segment> unwanted) throws IOException {
        if (unwanted.isEmpty()) {
            return 0;
        }
        if (unwanted.size() == segments.count()) {
            // 다 지워도 다음 오프셋은 이어지게 빈 파일 하나
            roll(unwanted.getLast());
        }
        startOffset = segments.endOf(unwanted.getLast()).orElseThrow();
        for (Segment segment : unwanted) {
            old.retire(segment);
            ProducerStates.delete(directory, segment.baseOffset());
        }
        epochs.truncateFromStart(startOffset);
        return unwanted.size();
    }

    synchronized void removeExpiredProducers(long now) {
        producers.removeExpired(now);
    }

    Path directory() {
        return directory;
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
    public Optional<Slice> read(long offset, int maxBytes, boolean atLeastOne) throws IOException {
        return read(offset, maxBytes, atLeastOne, false);
    }

    /**
     * offset 이 들어 있는 배치부터 그 파일 끝까지 - 크기 상한에서 잘려 마지막 배치가 모자랄 수 있음
     *
     * @param atLeastOne  첫 배치가 상한보다 커도 온전히
     * @param visibleOnly 소비자에게 보이는 데까지만
     * @return offset 이 범위 밖이거나 그 사이에 지워졌으면 없음
     */
    public Optional<Slice> read(long offset, int maxBytes, boolean atLeastOne, boolean visibleOnly)
            throws IOException {
        End end = this.end;
        long start = startOffset;
        if (offset < start || offset > end.offset) {
            return Optional.empty();
        }
        long visible = visible(end);
        Optional<End> last = visibleOnly ? endAt(visible, end) : Optional.of(end);
        if (last.isEmpty()) {
            return Optional.empty();
        }
        if (offset >= last.get().offset) {
            return endAt(offset, end).map(from -> new Slice(EMPTY,
                    new Position(offset, from.segment, from.position), start, visible, end.offset));
        }
        Optional<Segments.Place> first = segments.find(offset);
        if (first.isEmpty()) {
            return Optional.empty();
        }
        ByteBuffer records = read(first.get(), last.get(), maxBytes, atLeastOne);
        return Optional.of(new Slice(records, new Position(offset, first.get().segment().baseOffset(),
                first.get().position()), start, visible, end.offset));
    }

    private static ByteBuffer read(Segments.Place first, End last, int maxBytes, boolean atLeastOne)
            throws IOException {
        if (first.size() > maxBytes && !atLeastOne) {
            return EMPTY;
        }
        Segment segment = first.segment();
        int limit = segment.baseOffset() == last.segment ? last.position : segment.size();
        return segment.read(first.position(),
                Math.min(limit - first.position(), Math.max(maxBytes, first.size())));
    }

    /** offset 앞까지만 있다고 볼 때의 끝 - 그 사이에 지워졌으면 없음 */
    private Optional<End> endAt(long offset, End end) throws IOException {
        return offset >= end.offset ? Optional.of(end) : segments.find(offset)
                .map(place -> new End(offset, place.segment().baseOffset(), place.position()));
    }

    /**
     * position 부터 지금 끝까지의 바이트 수
     *
     * @param visibleOnly 소비자에게 보이는 데까지만
     * @return 그 뒤에 새 파일로 넘어갔거나 잘려 나갔으면 -1
     */
    public long bytesAfter(Position position, boolean visibleOnly) throws IOException {
        End end = this.end;
        Optional<End> last = visibleOnly ? endAt(visible(end), end) : Optional.of(end);
        if (last.isEmpty() || end.offset < position.offset) {
            return -1;
        }
        if (last.get().offset <= position.offset) {
            return 0;
        }
        return last.get().segment == position.segment ? last.get().position - position.bytes : -1;
    }

    /** 시각이 timestamp 이상인 첫 메시지 */
    public Optional<TimestampOffset> firstSince(long timestamp) throws IOException {
        return segments.firstSince(timestamp);
    }

    /** 가장 늦은 시각의 메시지 */
    public Optional<TimestampOffset> latest() throws IOException {
        return segments.latest();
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
                segments.last().seal();
                producers.save(directory, end.offset);
                ProducerStates.force(directory, end.offset);
                // 비어 있는 마지막 파일도 포함
                flush(end.offset, end.offset + 1);
            }
        } finally {
            closeFiles();
        }
    }

    /** 디스크에 내려 쓰지 않고 닫기 - 폴더째 지울 로그 */
    synchronized void abandon() throws IOException {
        closed = true;
        closeFiles();
    }

    private synchronized boolean closed() {
        return closed;
    }

    private void closeFiles() throws IOException {
        old.destroyRetired();
        segments.close();
    }

    /** 토픽-파티션 */
    @Override
    public String toString() {
        return directory.getFileName().toString();
    }
}
