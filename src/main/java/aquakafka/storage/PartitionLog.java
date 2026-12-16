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
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * 파티션 하나의 메시지 - 배치를 파일 끝에 이어 붙임, 폴더와 파일 이름은 Kafka 와 같음
 * 쓰기는 한 번에 하나, 읽기는 락 없이 저장이 끝난 데까지만
 */
public final class PartitionLog implements AutoCloseable {

    /** index.interval.bytes 기본값 */
    private static final int INDEX_INTERVAL = 4096;
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    /**
     * 저장이 끝난 자리
     *
     * @param offset         다음 메시지가 받을 오프셋
     * @param position       파일에서의 위치
     * @param maxTimestamp   지금까지 가장 늦은 시각 - 없으면 -1
     * @param latestPosition 그 시각이 들어 있는 배치의 위치
     */
    private record End(long offset, long position, long maxTimestamp, long latestPosition) {

        End after(RecordBatch batch) {
            boolean later = batch.maxTimestamp() > maxTimestamp;
            return new End(batch.lastOffset() + 1, position + batch.size(),
                    later ? batch.maxTimestamp() : maxTimestamp, later ? position : latestPosition);
        }
    }

    /** @param earlierMaxTimestamp 이 위치보다 앞에 있는 배치들의 가장 늦은 시각 */
    private record IndexEntry(long position, long earlierMaxTimestamp) {
    }

    /** @param logAppendTime 중복이면 처음 저장한 배치의 시각, 아니면 -1 */
    public record Appended(long baseOffset, long logAppendTime) {
    }

    /**
     * @param position  읽기 시작한 파일 위치
     * @param endOffset 읽은 시점의 끝
     */
    public record Slice(ByteBuffer records, long position, long endOffset) {
    }

    /** @param leaderEpoch 그 메시지를 받은 리더의 교체 횟수 */
    public record TimestampOffset(long timestamp, long offset, int leaderEpoch) {
    }

    private final Path file;
    private final ProducerStates producers = new ProducerStates();
    /** 배치의 첫 오프셋 → 위치, 일정 바이트마다 하나 - 나머지는 파일에서 이어서 찾음 */
    private final NavigableMap<Long, IndexEntry> index = new ConcurrentSkipListMap<>();
    private final Set<Runnable> watchers = ConcurrentHashMap.newKeySet();
    /** 첫 메시지 전에는 null - 빈 파티션은 파일을 만들지 않음 */
    private volatile FileChannel channel;
    private volatile End end = new End(0, 0, -1, 0);
    private long indexedPosition;

    private PartitionLog(Path file) {
        this.file = file;
    }

    /** 남아 있는 파일이 있으면 이어서 - 끝의 깨진 배치는 잘라 냄 */
    public static PartitionLog open(Path dataDir, String topic, int partition) throws IOException {
        Path file = dataDir.resolve(topic + "-" + partition).resolve("%020d.log".formatted(0));
        PartitionLog log = new PartitionLog(file);
        if (Files.exists(file)) {
            log.load();
        }
        return log;
    }

    private void load() throws IOException {
        long size = Files.size(file);
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            for (RecordBatch batch = readBatch(in, size); batch != null; batch = readBatch(in, size)) {
                advance(batch);
            }
        }
        channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
        if (end.position < size) {
            System.err.printf("[aqua-kafka] %s 끝의 깨진 %d바이트 제거%n", file, size - end.position);
            channel.truncate(end.position);
        }
    }

    /** @return 파일이 끝났거나 온전한 배치가 아니면 null */
    private RecordBatch readBatch(DataInputStream in, long fileSize) throws IOException {
        try {
            long baseOffset = in.readLong();
            int length = in.readInt();
            if (length < BatchFormat.HEADER_SIZE - BatchFormat.PREFIX_SIZE || length > fileSize - end.position) {
                return null;
            }
            ByteBuffer buffer = ByteBuffer.allocate(BatchFormat.PREFIX_SIZE + length).putLong(baseOffset)
                    .putInt(length);
            in.readFully(buffer.array(), BatchFormat.PREFIX_SIZE, length);
            RecordBatch batch = new RecordBatch(buffer);
            return batch.magic() == RecordBatch.MAGIC && batch.intact() && baseOffset == end.offset ? batch : null;
        } catch (EOFException e) {
            return null;
        }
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
        if (batch.hasProducerId()) {
            ProducerStates.Stored duplicate = producers.duplicateOf(batch);
            if (duplicate != null) {
                return new Appended(duplicate.baseOffset(), duplicate.maxTimestamp());
            }
            producers.check(batch);
        }
        if (channel == null) {
            Files.createDirectories(file.getParent());
            channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
        }
        batch.place(end.offset, leaderEpoch);
        ByteBuffer bytes = batch.bytes();
        while (bytes.hasRemaining()) {
            channel.write(bytes, end.position + bytes.position());
        }
        advance(batch);
        return new Appended(batch.baseOffset(), -1);
    }

    /** 파일에 들어간 배치를 읽을 수 있게 - end 를 맨 나중에 */
    private void advance(RecordBatch batch) {
        if (batch.hasProducerId()) {
            producers.add(batch);
        }
        if (index.isEmpty() || end.position - indexedPosition >= INDEX_INTERVAL) {
            index.put(batch.baseOffset(), new IndexEntry(end.position, end.maxTimestamp));
            indexedPosition = end.position;
        }
        end = end.after(batch);
    }

    public long endOffset() {
        return end.offset;
    }

    /**
     * offset 이 들어 있는 배치부터 - 크기 상한에서 잘려 마지막 배치가 모자랄 수 있음
     *
     * @param atLeastOne 첫 배치가 상한보다 커도 온전히
     * @return offset 이 범위 밖이면 null
     */
    public Slice read(long offset, int maxBytes, boolean atLeastOne) throws IOException {
        End end = this.end;
        if (offset < 0 || offset > end.offset) {
            return null;
        }
        if (offset == end.offset) {
            return new Slice(EMPTY, end.position, end.offset);
        }
        long position = index.floorEntry(offset).getValue().position;
        RecordBatch first = header(position);
        while (first.lastOffset() < offset) {
            position += first.size();
            first = header(position);
        }
        if (first.size() > maxBytes && !atLeastOne) {
            return new Slice(EMPTY, position, end.offset);
        }
        int size = (int) Math.min(end.position - position, Math.max(maxBytes, first.size()));
        return new Slice(readBytes(position, size), position, end.offset);
    }

    /** position 부터 지금 끝까지의 바이트 수 */
    public long bytesAfter(long position) {
        return end.position - position;
    }

    /** 시각이 timestamp 이상인 첫 메시지 - 없으면 null */
    public TimestampOffset firstSince(long timestamp) throws IOException {
        End end = this.end;
        if (end.maxTimestamp < timestamp) {
            return null;
        }
        long position = 0;
        for (Map.Entry<Long, IndexEntry> entry : index.entrySet()) {
            if (entry.getValue().earlierMaxTimestamp >= timestamp) {
                break;
            }
            position = entry.getValue().position;
        }
        RecordBatch batch = header(position);
        while (batch.maxTimestamp() < timestamp) {
            position += batch.size();
            batch = header(position);
        }
        return firstSince(timestamp, position, batch.size());
    }

    /** 가장 늦은 시각의 메시지 - 비어 있으면 null */
    public TimestampOffset latest() throws IOException {
        End end = this.end;
        return end.offset == 0 ? null
                : firstSince(end.maxTimestamp, end.latestPosition, header(end.latestPosition).size());
    }

    private TimestampOffset firstSince(long timestamp, long position, int size) throws IOException {
        RecordBatch batch = new RecordBatch(readBytes(position, size));
        if (batch.compression().readable()) {
            try (RecordReader records = new RecordReader(batch)) {
                while (records.next()) {
                    if (records.timestamp() >= timestamp) {
                        return new TimestampOffset(records.timestamp(), batch.baseOffset() + records.offsetDelta(),
                                batch.leaderEpoch());
                    }
                }
            }
        }
        // 풀 수 없는 압축 - 배치의 처음으로, 찾는 메시지를 지나치지 않게
        return new TimestampOffset(batch.baseTimestamp(), batch.baseOffset(), batch.leaderEpoch());
    }

    private RecordBatch header(long position) throws IOException {
        return new RecordBatch(readBytes(position, BatchFormat.HEADER_SIZE));
    }

    private ByteBuffer readBytes(long position, int size) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(size);
        while (bytes.hasRemaining()) {
            if (channel.read(bytes, position + bytes.position()) < 0) {
                throw new EOFException(file + " 이 기록보다 짧음");
            }
        }
        return bytes.flip();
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
        if (channel != null) {
            channel.force(true);
            channel.close();
        }
    }
}
