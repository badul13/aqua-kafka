package aquakafka.storage;

import aquakafka.protocol.BatchFormat;
import aquakafka.protocol.ErrorCode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** 클라이언트가 보낸 배치 검사 - 순서와 문구는 ProduceRequest.validateRecords·UnifiedLog·LogValidator */
public final class BatchValidator {

    /** message.max.bytes 기본값 */
    static final int MAX_BATCH_SIZE = 1024 * 1024 + BatchFormat.PREFIX_SIZE;
    /** message.timestamp.after.max.ms 기본값 - 이보다 먼 미래의 시각은 거절 */
    private static final long MAX_AHEAD_MILLIS = 3_600_000;
    /** ZSTD 를 받는 첫 Produce 버전 */
    private static final int ZSTD_VERSION = 7;

    private BatchValidator() {
    }

    /**
     * 요청의 레코드 바이트에서 배치 꺼내기 - 파티션마다 정확히 하나
     *
     * @param version Produce 요청 버전
     */
    public static RecordBatch single(ByteBuffer records, int version) {
        ByteBuffer in = records.duplicate();
        String prefix = "Produce requests with version " + version;
        RecordBatch batch = RecordBatch.next(in);
        if (batch == null) {
            throw invalid(prefix + " must have at least one record batch per partition");
        }
        if (batch.magic() != RecordBatch.MAGIC) {
            throw invalid(prefix + " are only allowed to contain record batches with magic version 2");
        }
        if (batch.size() < BatchFormat.HEADER_SIZE) {
            throw new BatchRejected(ErrorCode.CORRUPT_MESSAGE, "Record batch is smaller than its header");
        }
        if (version < ZSTD_VERSION && batch.compression() == Compression.ZSTD) {
            throw new BatchRejected(ErrorCode.UNSUPPORTED_COMPRESSION_TYPE,
                    prefix + " are not allowed to use ZStandard compression");
        }
        if (RecordBatch.next(in) != null) {
            throw invalid(prefix + " are only allowed to contain exactly one record batch per partition");
        }
        return batch;
    }

    /** @return 저장할 사본 - 가장 늦은 시각을 바로잡음 */
    static RecordBatch validate(RecordBatch batch) {
        checkHeader(batch);
        RecordBatch copy = batch.copy();
        if (batch.compression().readable()) {
            copy.correctMaxTimestamp(checkRecords(batch));
        }
        return copy;
    }

    private static void checkHeader(RecordBatch batch) {
        if (batch.baseOffset() != 0) {
            throw invalid("The baseOffset of the record batch should be 0, but it is " + batch.baseOffset());
        }
        if (batch.size() > MAX_BATCH_SIZE) {
            throw new BatchRejected(ErrorCode.MESSAGE_TOO_LARGE, "The record batch size is " + batch.size()
                    + " bytes which exceeds the maximum configured value of " + MAX_BATCH_SIZE);
        }
        if (!batch.intact()) {
            throw new BatchRejected(ErrorCode.CORRUPT_MESSAGE, "Record is corrupt");
        }
        if (batch.compression() == null) {
            throw new BatchRejected(ErrorCode.UNKNOWN_SERVER_ERROR, "Unknown compression type id");
        }
        if (batch.lastOffsetDelta() < 0 || batch.count() <= 0 || batch.lastOffsetDelta() + 1L != batch.count()) {
            throw invalid("Inconsistent batch offset range [0, " + batch.lastOffsetDelta() + "] and count of records "
                    + batch.count());
        }
        if (batch.control()) {
            throw invalid("Clients are not allowed to write control records");
        }
        if (batch.hasProducerId() && batch.baseSequence() < 0) {
            throw invalid("Invalid sequence number " + batch.baseSequence() + " in record batch with producerId "
                    + batch.producerId());
        }
    }

    /** @return 가장 늦은 시각 */
    private static long checkRecords(RecordBatch batch) {
        long now = System.currentTimeMillis();
        long latest = -1;
        List<BatchRejected.RecordError> errors = new ArrayList<>();
        try (RecordReader records = new RecordReader(batch)) {
            for (int i = 0; records.next(); i++) {
                long timestamp = records.timestamp();
                if (timestamp > now + MAX_AHEAD_MILLIS) {
                    errors.add(new BatchRejected.RecordError(i, "Timestamp " + timestamp + " of message with offset "
                            + records.offsetDelta() + " is out of range. The timestamp should be within ["
                            + (now - Long.MAX_VALUE) + ", " + (now + MAX_AHEAD_MILLIS) + "]"));
                }
                latest = Math.max(latest, timestamp);
            }
        } catch (IOException e) {
            throw new BatchRejected(ErrorCode.UNKNOWN_SERVER_ERROR, "Failed to decompress record stream");
        }
        if (!errors.isEmpty()) {
            throw new BatchRejected(ErrorCode.INVALID_TIMESTAMP,
                    "One or more records have been rejected due to invalid timestamp", errors);
        }
        return latest;
    }

    private static BatchRejected invalid(String message) {
        return new BatchRejected(ErrorCode.INVALID_RECORD, message);
    }
}
