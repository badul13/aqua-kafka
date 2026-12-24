package aquakafka.storage;

import aquakafka.protocol.BatchFormat;
import aquakafka.protocol.ByteWriter;
import aquakafka.protocol.ErrorCode;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/** 레코드 배치 하나 - 클라이언트가 보낸 모양 그대로 파일에 저장 (DefaultRecordBatch, magic 2) */
public final class RecordBatch {

    static final byte MAGIC = 2;

    private static final int LENGTH_AT = 8;
    private static final int LEADER_EPOCH_AT = 12;
    private static final int MAGIC_AT = 16;
    private static final int CRC_AT = 17;
    private static final int ATTRIBUTES_AT = 21;
    private static final int LAST_OFFSET_DELTA_AT = 23;
    private static final int BASE_TIMESTAMP_AT = 27;
    private static final int MAX_TIMESTAMP_AT = 35;
    private static final int PRODUCER_ID_AT = 43;
    private static final int PRODUCER_EPOCH_AT = 51;
    private static final int BASE_SEQUENCE_AT = 53;
    private static final int COUNT_AT = 57;

    private static final int LOG_APPEND_TIME_FLAG = 0x08;
    private static final int TRANSACTIONAL_FLAG = 0x10;
    private static final int CONTROL_FLAG = 0x20;

    /** magic 0 레코드의 최소 크기 (LegacyRecord.RECORD_OVERHEAD_V0) */
    private static final int MIN_LENGTH = 14;

    /** 배치의 시작이 0 */
    private final ByteBuffer buffer;

    /** @param buffer 배치 하나 또는 머리 61바이트만 */
    RecordBatch(ByteBuffer buffer) {
        this.buffer = buffer;
    }

    /**
     * in 의 다음 배치 - 원본 바이트를 가리킴 (ByteBufferLogInputStream)
     *
     * @return 남은 바이트가 배치 하나에 모자라면 없음
     * @throws BatchRejected 길이·형식 번호가 있을 수 없는 값
     */
    public static Optional<RecordBatch> next(ByteBuffer in) {
        int start = in.position();
        if (in.remaining() < BatchFormat.PREFIX_SIZE) {
            return Optional.empty();
        }
        int length = in.getInt(start + LENGTH_AT);
        if (length < MIN_LENGTH) {
            throw new BatchRejected(ErrorCode.CORRUPT_MESSAGE, "Record size " + length
                    + " is less than the minimum record overhead (" + MIN_LENGTH + ")");
        }
        if (in.remaining() <= MAGIC_AT) {
            return Optional.empty();
        }
        byte magic = in.get(start + MAGIC_AT);
        if (magic < 0 || magic > MAGIC) {
            throw new BatchRejected(ErrorCode.CORRUPT_MESSAGE, "Invalid magic found in record: " + magic);
        }
        if (length > in.remaining() - BatchFormat.PREFIX_SIZE) {
            return Optional.empty();
        }
        RecordBatch batch = new RecordBatch(in.slice(start, BatchFormat.PREFIX_SIZE + length));
        in.position(start + BatchFormat.PREFIX_SIZE + length);
        return Optional.of(batch);
    }

    /** in 에 남은 온전한 배치들 - 하나씩 꺼낼 때마다 읽음 */
    public static Iterable<RecordBatch> all(ByteBuffer in) {
        return () -> Stream.iterate(next(in), Optional::isPresent, before -> next(in))
                .map(Optional::orElseThrow).iterator();
    }

    /** 브로커가 직접 쓰는 배치 - 압축 없음, 시각은 모두 같음 (MemoryRecordsBuilder) */
    public static RecordBatch of(long timestamp, List<KeyValue> records) {
        return of(timestamp, records, 0);
    }

    /** 메시지가 아닌 브로커끼리의 표시 */
    public static RecordBatch control(long timestamp, KeyValue record) {
        return of(timestamp, List.of(record), CONTROL_FLAG);
    }

    private static RecordBatch of(long timestamp, List<KeyValue> records, int attributes) {
        ByteWriter body = new ByteWriter();
        for (int i = 0; i < records.size(); i++) {
            ByteWriter record = new ByteWriter();
            record.int8(0);
            record.varint(0);
            record.varint(i);
            write(records.get(i).key(), record);
            write(records.get(i).value(), record);
            record.varint(0);
            body.varint(record.size());
            body.bytes(record.toByteArray());
        }
        ByteBuffer buffer = ByteBuffer.allocate(BatchFormat.HEADER_SIZE + body.size());
        buffer.putInt(LENGTH_AT, buffer.capacity() - BatchFormat.PREFIX_SIZE)
                .putInt(LEADER_EPOCH_AT, -1)
                .put(MAGIC_AT, MAGIC)
                .putShort(ATTRIBUTES_AT, (short) attributes)
                .putInt(LAST_OFFSET_DELTA_AT, records.size() - 1)
                .putLong(BASE_TIMESTAMP_AT, timestamp)
                .putLong(MAX_TIMESTAMP_AT, timestamp)
                .putLong(PRODUCER_ID_AT, -1)
                .putShort(PRODUCER_EPOCH_AT, (short) -1)
                .putInt(COUNT_AT, records.size())
                .put(BatchFormat.HEADER_SIZE, body.toByteArray());
        RecordBatch batch = new RecordBatch(buffer);
        buffer.putInt(CRC_AT, batch.checksum());
        return batch;
    }

    private static void write(ByteBuffer content, ByteWriter out) {
        out.varint(content == null ? -1 : content.remaining());
        if (content != null) {
            out.bytes(content);
        }
    }

    /** @throws IOException 브로커가 풀 수 없는 압축이거나 내용이 깨짐 */
    public List<KeyValue> records() throws IOException {
        if (!compression().readable()) {
            throw new IOException("풀 수 없는 압축");
        }
        List<KeyValue> records = new ArrayList<>();
        try (RecordReader reader = new RecordReader(this, true)) {
            while (reader.next()) {
                records.add(reader.content());
            }
        } catch (BatchRejected e) {
            throw new IOException(e.getMessage(), e);
        }
        return records;
    }

    /** 요청 버퍼를 건드리지 않고 값을 고치기 위한 사본 */
    RecordBatch copy() {
        return new RecordBatch(ByteBuffer.allocate(buffer.capacity()).put(0, buffer, 0, buffer.capacity()));
    }

    ByteBuffer bytes() {
        return buffer.duplicate();
    }

    /** 머리에 적힌 크기 - 머리만 읽었어도 배치 전체 */
    public int size() {
        return BatchFormat.PREFIX_SIZE + buffer.getInt(LENGTH_AT);
    }

    public long baseOffset() {
        return buffer.getLong(0);
    }

    public long lastOffset() {
        return baseOffset() + lastOffsetDelta();
    }

    int lastOffsetDelta() {
        return buffer.getInt(LAST_OFFSET_DELTA_AT);
    }

    int leaderEpoch() {
        return buffer.getInt(LEADER_EPOCH_AT);
    }

    byte magic() {
        return buffer.get(MAGIC_AT);
    }

    public int count() {
        return buffer.getInt(COUNT_AT);
    }

    public long baseTimestamp() {
        return buffer.getLong(BASE_TIMESTAMP_AT);
    }

    long maxTimestamp() {
        return buffer.getLong(MAX_TIMESTAMP_AT);
    }

    long producerId() {
        return buffer.getLong(PRODUCER_ID_AT);
    }

    boolean hasProducerId() {
        return producerId() >= 0;
    }

    short producerEpoch() {
        return buffer.getShort(PRODUCER_EPOCH_AT);
    }

    int baseSequence() {
        return buffer.getInt(BASE_SEQUENCE_AT);
    }

    /** 최댓값 다음은 0 */
    int lastSequence() {
        return baseSequence() + lastOffsetDelta() & Integer.MAX_VALUE;
    }

    Compression compression() {
        return Compression.of(attributes() & BatchFormat.COMPRESSION_MASK);
    }

    boolean logAppendTime() {
        return (attributes() & LOG_APPEND_TIME_FLAG) != 0;
    }

    public boolean transactional() {
        return (attributes() & TRANSACTIONAL_FLAG) != 0;
    }

    /** 트랜잭션의 끝 표시 - 메시지 아님 */
    public boolean control() {
        return (attributes() & CONTROL_FLAG) != 0;
    }

    private short attributes() {
        return buffer.getShort(ATTRIBUTES_AT);
    }

    boolean intact() {
        return size() >= BatchFormat.HEADER_SIZE && buffer.getInt(CRC_AT) == checksum();
    }

    /** Attributes 부터 끝까지 - BaseOffset 과 PartitionLeaderEpoch 는 브로커가 고쳐 써도 그대로 */
    private int checksum() {
        CRC32C crc = new CRC32C();
        crc.update(buffer.slice(ATTRIBUTES_AT, buffer.capacity() - ATTRIBUTES_AT));
        return (int) crc.getValue();
    }

    /** 레코드 부분 - 압축된 그대로 */
    InputStream body() {
        return new ByteArrayInputStream(buffer.array(), buffer.arrayOffset() + BatchFormat.HEADER_SIZE,
                buffer.capacity() - BatchFormat.HEADER_SIZE);
    }

    void place(long baseOffset, int leaderEpoch) {
        buffer.putLong(0, baseOffset);
        buffer.putInt(LEADER_EPOCH_AT, leaderEpoch);
    }

    /** 레코드에서 직접 구한 값으로 - 시각 종류도 CreateTime 으로 */
    void correctMaxTimestamp(long maxTimestamp) {
        if (maxTimestamp() == maxTimestamp && !logAppendTime()) {
            return;
        }
        buffer.putShort(ATTRIBUTES_AT, (short) (attributes() & ~LOG_APPEND_TIME_FLAG));
        buffer.putLong(MAX_TIMESTAMP_AT, maxTimestamp);
        buffer.putInt(CRC_AT, checksum());
    }
}
