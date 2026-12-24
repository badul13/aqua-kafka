package aquakafka.storage;

import aquakafka.protocol.BatchFormat;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * 파티션 로그의 한 토막 - 메시지 파일과 색인 둘, 이름은 첫 오프셋 (LogSegment)
 * 쓰기는 파티션 로그의 락 안에서, 읽기는 아무 스레드나
 */
final class Segment implements AutoCloseable {

    static final String LOG = ".log";
    /** 지우기로 한 파일 - 읽던 요청이 끝날 때까지 이름만 바꿔 둠 */
    static final String DELETED = ".deleted";
    static final List<String> SUFFIXES = List.of(LOG, Index.Kind.OFFSET.suffix, Index.Kind.TIME.suffix);

    /** @param offset 그 시각이 든 배치의 마지막 오프셋 */
    record Latest(long timestamp, long offset) {
    }

    private final Path directory;
    private final long baseOffset;
    private final int indexInterval;
    private final long openedAt = System.currentTimeMillis();
    private volatile long modifiedAt;
    private final FileChannel log;
    private final Index offsets;
    private final Index times;
    private final boolean damaged;
    private volatile int size;
    private volatile Latest latest;
    private int sinceIndexed;
    /** 첫 배치의 가장 늦은 시각 - 파일이 비어 있으면 -1 */
    private long firstTimestamp = -1;

    private Segment(Path directory, long baseOffset, int indexInterval, boolean damaged) throws IOException {
        this.directory = directory;
        this.baseOffset = baseOffset;
        this.indexInterval = indexInterval;
        log = FileChannel.open(path(LOG), StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        try {
            offsets = Index.open(path(Index.Kind.OFFSET.suffix), Index.Kind.OFFSET, baseOffset);
            try {
                times = Index.open(path(Index.Kind.TIME.suffix), Index.Kind.TIME, baseOffset);
            } catch (IOException | RuntimeException e) {
                offsets.close();
                throw e;
            }
        } catch (IOException | RuntimeException e) {
            log.close();
            throw e;
        }
        size = Math.toIntExact(log.size());
        modifiedAt = Files.getLastModifiedTime(path(LOG)).toMillis();
        latest = new Latest(times.last().key(), times.last().value());
        this.damaged = damaged || offsets.damaged() || times.damaged();
        if (size >= BatchFormat.HEADER_SIZE) {
            firstTimestamp = new RecordBatch(read(0, BatchFormat.HEADER_SIZE)).maxTimestamp();
        }
    }

    /** 빈 세그먼트 */
    static Segment create(Path directory, long baseOffset, int indexInterval) throws IOException {
        Files.createDirectories(directory);
        for (String suffix : SUFFIXES) {
            Files.deleteIfExists(directory.resolve(fileName(baseOffset, suffix)));
        }
        return new Segment(directory, baseOffset, indexInterval, false);
    }

    /** 있던 세그먼트 - 색인 파일이 없으면 손상으로 */
    static Segment open(Path directory, long baseOffset, int indexInterval) throws IOException {
        boolean complete = SUFFIXES.stream()
                .allMatch(suffix -> Files.exists(directory.resolve(fileName(baseOffset, suffix))));
        return new Segment(directory, baseOffset, indexInterval, !complete);
    }

    static String fileName(long offset, String suffix) {
        return "%020d%s".formatted(offset, suffix);
    }

    static long offsetOf(String fileName) {
        return Long.parseLong(fileName.substring(0, fileName.indexOf('.')));
    }

    private Path path(String suffix) {
        return directory.resolve(fileName(baseOffset, suffix));
    }

    long baseOffset() {
        return baseOffset;
    }

    int size() {
        return size;
    }

    Latest latest() {
        return latest;
    }

    /** 시각이 적힌 메시지가 없으면 마지막으로 고친 시각 */
    long largestTimestamp() {
        long timestamp = latest.timestamp;
        return timestamp >= 0 ? timestamp : modifiedAt;
    }

    /** batch 를 넣기 전에 새 파일로 넘어가야 하는지 (LogSegment.shouldRoll) */
    boolean full(RecordBatch batch, long lastOffset, LogConfig config) {
        long waited = firstTimestamp >= 0 ? batch.maxTimestamp() - firstTimestamp
                : System.currentTimeMillis() - openedAt;
        return size > config.segmentBytes() - batch.size() || size > 0 && waited > config.rollMillis()
                || lastOffset - baseOffset > Integer.MAX_VALUE;
    }

    /** @param batch 오프셋까지 정해진 배치 - 실패하면 다음 쓰기가 같은 자리를 덮음 */
    void append(RecordBatch batch) throws IOException {
        ByteBuffer bytes = batch.bytes();
        int position = size;
        while (bytes.hasRemaining()) {
            log.write(bytes, (long) position + bytes.position());
        }
        track(batch);
        modifiedAt = System.currentTimeMillis();
    }

    /** 파일에 들어간 배치를 색인과 기록에 - size 를 맨 나중에 */
    private void track(RecordBatch batch) throws IOException {
        Latest newest = batch.maxTimestamp() > latest.timestamp
                ? new Latest(batch.maxTimestamp(), batch.lastOffset()) : latest;
        if (sinceIndexed > indexInterval) {
            Index.Tail before = offsets.tail();
            offsets.put(batch.lastOffset(), size);
            try {
                indexTime(newest);
            } catch (IOException e) {
                offsets.restore(before);
                throw e;
            }
            sinceIndexed = 0;
        }
        if (size == 0) {
            firstTimestamp = batch.maxTimestamp();
        }
        sinceIndexed += batch.size();
        latest = newest;
        size += batch.size();
    }

    private void indexTime(Latest latest) throws IOException {
        if (latest.timestamp > times.last().key()) {
            times.put(latest.timestamp, latest.offset);
        }
    }

    /** 더 쓰지 않을 때 - 가장 늦은 시각을 색인에 남기고 실패한 쓰기의 찌꺼기 제거 */
    void seal() throws IOException {
        indexTime(latest);
        offsets.trim();
        times.trim();
        if (log.size() > size) {
            log.truncate(size);
        }
    }

    boolean damaged() {
        return damaged;
    }

    /**
     * 마지막 색인부터 끝까지 배치 머리만 훑음
     *
     * @return 다음 메시지가 받을 오프셋 - 배치가 파일 끝과 안 맞으면 -1
     */
    long findEnd() throws IOException {
        long next = baseOffset;
        long position = offsets.last().value();
        if (offsets.tail().count() > 0 && position >= size) {
            return -1;
        }
        while (position < size) {
            if (size - position < BatchFormat.HEADER_SIZE) {
                return -1;
            }
            RecordBatch batch = new RecordBatch(read((int) position, BatchFormat.HEADER_SIZE));
            if (batch.magic() != RecordBatch.MAGIC || batch.size() < BatchFormat.HEADER_SIZE
                    || batch.size() > size - position || batch.lastOffset() < next) {
                return -1;
            }
            next = batch.lastOffset() + 1;
            position += batch.size();
        }
        return next;
    }

    /**
     * 처음부터 다시 읽어 온전한 배치까지만 남기고 색인을 새로 만듦
     *
     * @return 잘라 낸 바이트 수
     */
    int recover() throws IOException {
        int before = size;
        offsets.reset();
        times.reset();
        latest = new Latest(times.last().key(), times.last().value());
        firstTimestamp = -1;
        sinceIndexed = 0;
        size = 0;
        long next = baseOffset;
        try (DataInputStream in = input(0)) {
            Optional<RecordBatch> batch = readWhole(in, next, before);
            while (batch.isPresent()) {
                track(batch.get());
                next = batch.get().lastOffset() + 1;
                batch = readWhole(in, next, before - size);
            }
        }
        sinceIndexed = 0;
        seal();
        return before - size;
    }

    /** offset 부터 시작하는 온전한 배치 - 파일이 끝났거나 깨졌으면 없음 */
    private static Optional<RecordBatch> readWhole(DataInputStream in, long offset, int left) throws IOException {
        try {
            long baseOffset = in.readLong();
            int length = in.readInt();
            if (length < BatchFormat.HEADER_SIZE - BatchFormat.PREFIX_SIZE
                    || length > left - BatchFormat.PREFIX_SIZE) {
                return Optional.empty();
            }
            ByteBuffer buffer = ByteBuffer.allocate(BatchFormat.PREFIX_SIZE + length).putLong(baseOffset)
                    .putInt(length);
            in.readFully(buffer.array(), BatchFormat.PREFIX_SIZE, length);
            return Optional.of(new RecordBatch(buffer)).filter(batch -> batch.baseOffset() == offset
                    && batch.magic() == RecordBatch.MAGIC && batch.intact() && batch.lastOffsetDelta() >= 0);
        } catch (EOFException e) {
            return Optional.empty();
        }
    }

    /** offset 이 든 배치부터 끝까지 머리만 차례로 */
    void headers(long offset, Consumer<RecordBatch> visitor) throws IOException {
        Optional<Segments.Place> start = find(offset);
        if (start.isEmpty()) {
            return;
        }
        try (DataInputStream in = input(start.get().position())) {
            for (int position = start.get().position(); position < size; ) {
                byte[] header = new byte[BatchFormat.HEADER_SIZE];
                in.readFully(header);
                RecordBatch batch = checked(new RecordBatch(ByteBuffer.wrap(header)), position);
                visitor.accept(batch);
                in.skipNBytes(batch.size() - BatchFormat.HEADER_SIZE);
                position += batch.size();
            }
        }
    }

    private DataInputStream input(int position) throws IOException {
        DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path(LOG)), 1 << 16));
        try {
            in.skipNBytes(position);
            return in;
        } catch (IOException e) {
            in.close();
            throw e;
        }
    }

    /** offset 이 든 배치 - 뒤쪽이 비어 있으면 그다음 배치, 이 파일에 없으면 없음 */
    Optional<Segments.Place> find(long offset) throws IOException {
        int end = size;
        for (int position = (int) offsets.floor(offset).value(); position < end; ) {
            RecordBatch batch = header(position);
            if (batch.lastOffset() >= offset) {
                return Optional.of(new Segments.Place(this, position, batch.size()));
            }
            position += batch.size();
        }
        return Optional.empty();
    }

    /** 시각이 timestamp 이상인 첫 메시지 */
    Optional<PartitionLog.TimestampOffset> firstSince(long timestamp) throws IOException {
        return firstSince(timestamp, (int) offsets.floor(times.floor(timestamp).value()).value());
    }

    /** 가장 늦은 시각의 메시지 */
    Optional<PartitionLog.TimestampOffset> latestMessage() throws IOException {
        Latest latest = this.latest;
        return firstSince(latest.timestamp, (int) offsets.floor(latest.offset).value());
    }

    private Optional<PartitionLog.TimestampOffset> firstSince(long timestamp, int from) throws IOException {
        int end = size;
        for (int position = from; position < end; ) {
            RecordBatch batch = header(position);
            if (batch.maxTimestamp() >= timestamp) {
                Optional<PartitionLog.TimestampOffset> found =
                        firstIn(new RecordBatch(read(position, batch.size())), timestamp);
                if (found.isPresent()) {
                    return found;
                }
            }
            position += batch.size();
        }
        return Optional.empty();
    }

    private static Optional<PartitionLog.TimestampOffset> firstIn(RecordBatch batch, long timestamp)
            throws IOException {
        if (!batch.compression().readable()) {
            // 풀 수 없는 압축 - 배치의 처음으로, 찾는 메시지를 지나치지 않게
            return Optional.of(new PartitionLog.TimestampOffset(batch.baseTimestamp(), batch.baseOffset(),
                    batch.leaderEpoch()));
        }
        try (RecordReader records = new RecordReader(batch)) {
            while (records.next()) {
                if (records.timestamp() >= timestamp) {
                    return Optional.of(new PartitionLog.TimestampOffset(records.timestamp(),
                            batch.baseOffset() + records.offsetDelta(), batch.leaderEpoch()));
                }
            }
        }
        return Optional.empty();
    }

    private RecordBatch header(int position) throws IOException {
        return checked(new RecordBatch(read(position, BatchFormat.HEADER_SIZE)), position);
    }

    /** 크기가 깨진 머리를 따라가면 끝나지 않음 */
    private RecordBatch checked(RecordBatch batch, int position) throws IOException {
        if (batch.size() < BatchFormat.HEADER_SIZE) {
            throw new IOException(path(LOG) + " 의 " + position + " 바이트 자리 배치 손상");
        }
        return batch;
    }

    ByteBuffer read(int position, int length) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(length);
        while (bytes.hasRemaining()) {
            if (log.read(bytes, (long) position + bytes.position()) < 0) {
                throw new EOFException(path(LOG) + " 이 기록보다 짧음");
            }
        }
        return bytes.flip();
    }

    /**
     * offset 이 든 배치부터 끝까지 잘라 냄 - 배치 중간이면 그 배치의 처음부터
     *
     * @return 다음 메시지가 받을 오프셋
     */
    long truncate(long offset) throws IOException {
        Optional<Segments.Place> first = find(offset);
        if (first.isPresent()) {
            offsets.truncate(offset);
            times.truncate(offset);
            size = first.get().position();
            log.truncate(size);
            modifiedAt = System.currentTimeMillis();
        }
        if (size == 0) {
            firstTimestamp = -1;
        }
        return refreshLatest();
    }

    /** 남은 메시지 중 가장 늦은 시각 - 마지막 색인 뒤는 직접 읽음 */
    private long refreshLatest() throws IOException {
        Latest newest = new Latest(times.last().key(), times.last().value());
        long next = baseOffset;
        int from = (int) offsets.last().value();
        for (int position = from; position < size; ) {
            RecordBatch batch = header(position);
            if (batch.maxTimestamp() > newest.timestamp) {
                newest = new Latest(batch.maxTimestamp(), batch.lastOffset());
            }
            next = batch.lastOffset() + 1;
            position += batch.size();
        }
        sinceIndexed = size - from;
        latest = newest;
        return next;
    }

    /** 디스크까지 */
    void force() throws IOException {
        log.force(true);
        offsets.force();
        times.force();
    }

    /** 다시 켜도 안 보이게 이름만 바꿈 - 열려 있던 읽기는 그대로 진행 */
    void retire() throws IOException {
        for (String suffix : SUFFIXES) {
            Files.move(path(suffix), path(suffix + DELETED));
        }
    }

    /** 실제로 삭제 - 이름을 못 바꾼 파일까지 */
    void destroy() throws IOException {
        close();
        for (String suffix : SUFFIXES) {
            Files.deleteIfExists(path(suffix));
            Files.deleteIfExists(path(suffix + DELETED));
        }
    }

    @Override
    public void close() throws IOException {
        try {
            log.close();
        } finally {
            try {
                offsets.close();
            } finally {
                times.close();
            }
        }
    }
}
