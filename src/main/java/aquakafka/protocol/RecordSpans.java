package aquakafka.protocol;

import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Type.INT16;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.INT64;
import static aquakafka.protocol.Type.INT8;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/** 레코드 배치를 필드 단위로 나눔 - 화면용, 형식은 DefaultRecordBatch·DefaultRecord */
final class RecordSpans {

    private static final Schema HEADER = Schema.of("RecordBatch", "none",
            field("BaseOffset", INT64, "0+"),
            field("BatchLength", INT32, "0+"),
            field("PartitionLeaderEpoch", INT32, "0+"),
            field("Magic", INT8, "0+"),
            field("Crc", INT32, "0+"),
            field("Attributes", INT16, "0+"),
            field("LastOffsetDelta", INT32, "0+"),
            field("BaseTimestamp", INT64, "0+"),
            field("MaxTimestamp", INT64, "0+"),
            field("ProducerId", INT64, "0+"),
            field("ProducerEpoch", INT16, "0+"),
            field("BaseSequence", INT32, "0+"),
            field("RecordCount", INT32, "0+"));

    private RecordSpans() {
    }

    /** 응답은 크기 상한에서 잘려 마지막 배치가 모자랄 수 있음 */
    static void read(ByteBuffer in, int end, Spans spans) {
        int limit = in.limit();
        for (int i = 0; in.position() < end; i++) {
            int start = in.position();
            int span = spans.openItem(i, "struct", start);
            int batchEnd = end;
            try {
                if (end - start >= BatchFormat.HEADER_SIZE) {
                    batchEnd = (int) Math.clamp((long) start + BatchFormat.PREFIX_SIZE + in.getInt(start + 8),
                            start + BatchFormat.HEADER_SIZE, end);
                }
                in.limit(batchEnd);
                readBatch(in, spans);
            } catch (BufferUnderflowException | InvalidRequestException e) {
                spans.abandon(span, batchEnd);
            }
            in.limit(limit).position(batchEnd);
            spans.close(span, batchEnd, 0, null);
        }
    }

    private static void readBatch(ByteBuffer in, Spans spans) {
        Struct header = Codec.read(HEADER, 0, in, spans);
        if ((header.int16("Attributes") & BatchFormat.COMPRESSION_MASK) != 0) {
            int span = spans.open("CompressedRecords", "bytes", in.position());
            spans.close(span, in.limit(), 0, in.remaining() + " bytes");
            return;
        }
        for (int i = 0; in.hasRemaining(); i++) {
            int span = spans.openItem(i, "struct", in.position());
            readRecord(in, spans);
            spans.close(span, in.position(), 0, null);
        }
    }

    private static void readRecord(ByteBuffer in, Spans spans) {
        readVarint("Length", in, spans);
        int span = spans.open("Attributes", "int8", in.position());
        byte attributes = in.get();
        spans.close(span, in.position(), 0, attributes);
        span = spans.open("TimestampDelta", "varlong", in.position());
        long timestampDelta = Varints.readLong(in);
        spans.close(span, in.position(), 0, timestampDelta);
        readVarint("OffsetDelta", in, spans);
        readBytes("Key", in, spans);
        readBytes("Value", in, spans);
        int headers = readVarint("HeaderCount", in, spans);
        for (int i = 0; i < headers; i++) {
            readBytes("HeaderKey", in, spans);
            readBytes("HeaderValue", in, spans);
        }
    }

    private static int readVarint(String name, ByteBuffer in, Spans spans) {
        int span = spans.open(name, "varint", in.position());
        int value = Varints.readInt(in);
        spans.close(span, in.position(), 0, value);
        return value;
    }

    private static void readBytes(String name, ByteBuffer in, Spans spans) {
        int start = in.position();
        int span = spans.open(name, "bytes", start);
        int length = Varints.readInt(in);
        int prefix = in.position() - start;
        if (length > in.remaining()) {
            throw new BufferUnderflowException();
        }
        byte[] bytes = null;
        if (length >= 0) {
            bytes = new byte[length];
            in.get(bytes);
        }
        spans.close(span, in.position(), prefix, text(bytes));
    }

    /** 글자로 읽히지 않으면 16진수 */
    private static String text(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        try {
            String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            if (text.chars().noneMatch(c -> Character.isISOControl(c) && !Character.isWhitespace(c))) {
                return text;
            }
        } catch (CharacterCodingException e) {
            // 아래에서 16진수로
        }
        return HexFormat.of().formatHex(bytes);
    }
}
