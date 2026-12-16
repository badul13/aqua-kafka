package aquakafka.storage;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Varints;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * 배치 안 레코드를 앞에서부터 하나씩 - 시각과 순서만 읽고 내용은 건너뜀 (DefaultRecord.readPartiallyFrom)
 * 압축을 풀면 얼마나 커질지 몰라 한꺼번에 메모리에 올리지 않음
 */
final class RecordReader implements AutoCloseable {

    private final RecordBatch batch;
    private final InputStream in;
    private int read;
    private int offsetDelta;
    private long timestamp;
    /** 지금 레코드에서 아직 읽지 않은 바이트 */
    private long left;

    /** @throws IOException 압축 형식이 깨짐 */
    RecordReader(RecordBatch batch) throws IOException {
        this.batch = batch;
        in = new BufferedInputStream(batch.compression().open(batch.body()));
    }

    int offsetDelta() {
        return offsetDelta;
    }

    long timestamp() {
        return timestamp;
    }

    /**
     * 다음 레코드로
     *
     * @return 머리에 적힌 개수만큼 읽었으면 false
     * @throws BatchRejected 적힌 길이와 실제 내용이 다름
     */
    boolean next() throws IOException {
        if (read == batch.count()) {
            if (in.read() >= 0) {
                throw invalid("Incorrect declared batch size, records still remaining in file");
            }
            return false;
        }
        readRecord();
        read++;
        return true;
    }

    private void readRecord() throws IOException {
        left = Long.MAX_VALUE;
        left = readVarint();
        skip(1); // 속성 - 쓰이는 비트 없음
        long timestampDelta = readVarint();
        timestamp = batch.logAppendTime() ? batch.maxTimestamp() : batch.baseTimestamp() + timestampDelta;
        offsetDelta = (int) readVarint();
        skip(readVarint());
        skip(readVarint());
        long headers = readVarint();
        if (headers < 0) {
            throw invalid("Found invalid number of record headers " + headers);
        }
        for (long i = 0; i < headers; i++) {
            long keyLength = readVarint();
            if (keyLength < 0) {
                throw invalid("Invalid negative header key size " + keyLength);
            }
            skip(keyLength);
            skip(readVarint());
        }
        if (left != 0) {
            throw invalid("Invalid record size: " + left + " bytes left in record payload");
        }
    }

    private long readVarint() throws IOException {
        long value = 0;
        for (int shift = 0; shift < 70; shift += 7) {
            int b = in.read();
            if (b < 0) {
                throw endedEarly();
            }
            consume(1);
            value |= (b & 0x7fL) << shift;
            if (b < 0x80) {
                return Varints.zigzag(value);
            }
        }
        throw invalid("Varint is too long");
    }

    /** 음수 길이는 null - 건너뛸 내용 없음 */
    private void skip(long count) throws IOException {
        if (count <= 0) {
            return;
        }
        consume(count);
        while (count > 0) {
            long skipped = in.skip(count);
            if (skipped == 0 && in.read() >= 0) {
                skipped = 1;
            }
            if (skipped == 0) {
                throw endedEarly();
            }
            count -= skipped;
        }
    }

    private void consume(long count) {
        if (count > left) {
            throw invalid("Found invalid record structure");
        }
        left -= count;
    }

    /** 압축이 중간에 끊긴 것과는 다름 - 그쪽은 IOException */
    private static BatchRejected endedEarly() {
        return invalid("Incorrect declared batch size, premature EOF reached");
    }

    private static BatchRejected invalid(String message) {
        return new BatchRejected(ErrorCode.INVALID_RECORD, message);
    }

    @Override
    public void close() throws IOException {
        in.close();
    }
}
