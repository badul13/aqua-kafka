package aquakafka.protocol;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.FieldNames.*;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 소비자들이 그룹 요청의 bytes 에 담는 내용 - 무엇을 구독하는지, 누가 무엇을 맡는지 (ConsumerProtocol)
 * 브로커는 뜻을 몰라도 전달만 하면 됨 - 구독 토픽 확인과 화면에만 사용
 * 앞 2바이트가 버전, 새 버전은 뒤에 덧붙이기만 해서 v0 으로도 읽힘
 */
public final class ConsumerProtocol {

    /** 이 형식을 쓰는 그룹 종류 */
    public static final String TYPE = "consumer";

    private static final int MAX_VERSION = 3;

    private static final Schema SUBSCRIBED = Schema.of("ConsumerProtocolSubscription", "none",
            field(SUBSCRIBED_TOPICS, "0+"),
            field(USER_DATA, "0+").nullable("0+").fallback(null),
            array(OWNED_PARTITIONS, "1+",
                    field(TOPIC, "1+"),
                    field(PARTITION_NUMBERS, "1+")),
            field(GENERATION_ID, "2+").fallback(-1),
            field(RACK_ID, "3+").nullable("3+").fallback(null));

    private static final Schema ASSIGNED = Schema.of("ConsumerProtocolAssignment", "none",
            array(ASSIGNED_PARTITIONS, "0+",
                    field(TOPIC, "0+"),
                    field(PARTITION_NUMBERS, "0+")),
            field(USER_DATA, "0+").nullable("0+").fallback(null));

    /** 이 내용이 담기는 필드 */
    private static final Map<FieldName<?>, Schema> CONTENTS = Map.of(PROTOCOL_METADATA, SUBSCRIBED,
            MEMBER_METADATA, SUBSCRIBED, ASSIGNMENT, ASSIGNED, MEMBER_ASSIGNMENT, ASSIGNED);

    private ConsumerProtocol() {
    }

    /** 구독하는 토픽 이름 - 이 형식으로 읽힐 때만 */
    public static Optional<List<String>> topics(ByteBuffer subscription) {
        return first(SUBSCRIBED, subscription).map(message -> message.strings(SUBSCRIBED_TOPICS));
    }

    /** @return 토픽마다 Topic 과 Partitions - 읽을 수 없으면 빈 목록 */
    public static List<Struct> assigned(ByteBuffer assignment) {
        return first(ASSIGNED, assignment).map(message -> message.structs(ASSIGNED_PARTITIONS)).orElse(List.of());
    }

    private static Optional<Struct> first(Schema schema, ByteBuffer bytes) {
        ByteBuffer in = bytes.duplicate();
        try {
            in.getShort();
            return Optional.of(Codec.read(schema, 0, in, Spans.NONE));
        } catch (BufferUnderflowException | InvalidRequestException e) {
            return Optional.empty();
        }
    }

    /** 다른 종류의 그룹은 bytes 의 모양도 다름 - 남는 바이트 없이 읽힐 때만 필드로 */
    static void read(FieldName<?> field, ByteBuffer in, int end, Spans spans) {
        Schema schema = CONTENTS.get(field);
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
