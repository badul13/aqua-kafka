package aquakafka.protocol;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.arrayOf;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Type.BYTES;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.STRING;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * 소비자들이 그룹 요청의 bytes 에 담는 내용 - 무엇을 구독하는지, 누가 무엇을 맡는지 (ConsumerProtocol)
 * 브로커는 뜻을 몰라도 전달만 하면 됨 - 구독 토픽 확인과 화면에만 사용
 * 앞 2바이트가 버전, 새 버전은 뒤에 덧붙이기만 해서 v0 으로도 읽힘
 */
public final class ConsumerProtocol {

    /** 이 형식을 쓰는 그룹 종류 */
    public static final String TYPE = "consumer";

    private static final int MAX_VERSION = 3;

    private static final Schema SUBSCRIPTION = Schema.of("ConsumerProtocolSubscription", "none",
            arrayOf("Topics", STRING, "0+"),
            field("UserData", BYTES, "0+").nullable("0+").fallback(null),
            array("OwnedPartitions", "1+",
                    field("Topic", STRING, "1+"),
                    arrayOf("Partitions", INT32, "1+")),
            field("GenerationId", INT32, "2+").fallback(-1),
            field("RackId", STRING, "3+").nullable("3+").fallback(null));

    private static final Schema ASSIGNMENT = Schema.of("ConsumerProtocolAssignment", "none",
            array("AssignedPartitions", "0+",
                    field("Topic", STRING, "0+"),
                    arrayOf("Partitions", INT32, "0+")),
            field("UserData", BYTES, "0+").nullable("0+").fallback(null));

    private ConsumerProtocol() {
    }

    /** @return 구독하는 토픽 이름 - 읽을 수 없으면 null */
    public static List<String> topics(ByteBuffer subscription) {
        Struct message = first(SUBSCRIPTION, subscription);
        return message == null ? null : message.strings("Topics");
    }

    /** @return 토픽마다 Topic 과 Partitions - 읽을 수 없으면 빈 목록 */
    public static List<Struct> assigned(ByteBuffer assignment) {
        Struct message = first(ASSIGNMENT, assignment);
        return message == null ? List.of() : message.structs("AssignedPartitions");
    }

    private static Struct first(Schema schema, ByteBuffer bytes) {
        ByteBuffer in = bytes.duplicate();
        try {
            in.getShort();
            return Codec.read(schema, 0, in, Spans.NONE);
        } catch (BufferUnderflowException | InvalidRequestException e) {
            return null;
        }
    }

    /** 다른 종류의 그룹은 bytes 의 모양도 다름 - 남는 바이트 없이 읽힐 때만 필드로 */
    static void read(String field, ByteBuffer in, int end, Spans spans) {
        Schema schema = switch (field) {
            case "Metadata", "MemberMetadata" -> SUBSCRIPTION;
            case "Assignment", "MemberAssignment" -> ASSIGNMENT;
            default -> null;
        };
        int start = in.position();
        if (schema == null || end - start < Short.BYTES) {
            return;
        }
        int version = in.getShort(start);
        if (version < 0 || version > MAX_VERSION || !fits(schema, version, in.slice(start + 2, end - start - 2))) {
            return;
        }
        int span = spans.open("Version", "int16", start);
        spans.close(span, start + 2, 0, version);
        Codec.read(schema, version, in.position(start + 2), spans);
    }

    private static boolean fits(Schema schema, int version, ByteBuffer body) {
        try {
            Codec.read(schema, version, body, Spans.NONE);
            return !body.hasRemaining();
        } catch (InvalidRequestException e) {
            return false;
        }
    }
}
