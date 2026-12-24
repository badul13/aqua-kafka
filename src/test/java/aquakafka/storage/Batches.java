package aquakafka.storage;

import aquakafka.protocol.BatchFormat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32C;
import java.util.zip.GZIPOutputStream;

/** 시험용 레코드 배치 - 클라이언트가 만드는 모양 */
public final class Batches {

    /** 프로듀서가 보낸 배치의 시각 - 오래된 프로듀서는 재시작할 때 잊으므로 지금 */
    static final long NOW = System.currentTimeMillis();

    private Batches() {
    }

    /** 1ms 간격의 시각 */
    public static ByteBuffer of(long timestamp, String... values) {
        return build(timestamp, -1, -1, false, values);
    }

    public static ByteBuffer gzip(long timestamp, String... values) {
        return build(timestamp, -1, -1, true, values);
    }

    public static ByteBuffer from(long producerId, int sequence, String... values) {
        return build(NOW, producerId, sequence, false, values);
    }

    private static ByteBuffer build(long timestamp, long producerId, int sequence, boolean gzip, String... values) {
        ByteArrayOutputStream records = new ByteArrayOutputStream();
        try (OutputStream out = gzip ? new GZIPOutputStream(records) : records) {
            for (int i = 0; i < values.length; i++) {
                out.write(record(i, values[i]));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        ByteBuffer batch = ByteBuffer.allocate(BatchFormat.HEADER_SIZE + records.size());
        batch.putLong(0).putInt(batch.capacity() - BatchFormat.PREFIX_SIZE).putInt(-1).put(RecordBatch.MAGIC)
                .putInt(0).putShort((short) (gzip ? 1 : 0)).putInt(values.length - 1)
                .putLong(timestamp).putLong(timestamp + values.length - 1)
                .putLong(producerId).putShort((short) (producerId < 0 ? -1 : 0)).putInt(sequence)
                .putInt(values.length).put(records.toByteArray());
        return seal(batch.flip());
    }

    /** 값을 고친 뒤 CRC 다시 계산 */
    static ByteBuffer seal(ByteBuffer batch) {
        CRC32C crc = new CRC32C();
        crc.update(batch.slice(21, batch.capacity() - 21));
        return batch.putInt(17, (int) crc.getValue());
    }

    private static byte[] record(int index, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.write(0);
        varint(body, index);
        varint(body, index);
        varint(body, -1);
        varint(body, bytes.length);
        body.writeBytes(bytes);
        varint(body, 0);
        ByteArrayOutputStream record = new ByteArrayOutputStream();
        varint(record, body.size());
        record.writeBytes(body.toByteArray());
        return record.toByteArray();
    }

    private static void varint(ByteArrayOutputStream out, int value) {
        int left = value << 1 ^ value >> 31;
        while ((left & ~0x7f) != 0) {
            out.write(left & 0x7f | 0x80);
            left >>>= 7;
        }
        out.write(left);
    }
}
