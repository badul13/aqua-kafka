package aquakafka.protocol;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * 메시지 정의대로 바이트 ↔ Struct
 * flexible 버전 - 길이를 uvarint(길이 + 1, null 은 0)로, 구조체마다 끝에 태그 구역
 * 그 전 버전 - 문자열 길이 int16, 배열 길이 int32, null 은 -1
 */
public final class Codec {

    private Codec() {
    }

    /**
     * @param spans 필드별 바이트 위치 기록 - 화면용, 필요 없으면 Spans.NONE
     * @throws InvalidRequestException 바이트 부족·잘못된 길이
     */
    public static Struct read(Schema schema, int version, ByteBuffer in, Spans spans) {
        try {
            return readStruct(schema.fields(), version, schema.flexible().contains(version), in, spans);
        } catch (BufferUnderflowException e) {
            throw new InvalidRequestException(schema.name() + " v" + version + ": unexpected end of message");
        }
    }

    public static void write(Schema schema, int version, Struct value, ByteWriter out) {
        writeStruct(schema.name(), schema.fields(), version, schema.flexible().contains(version), value, out);
    }

    private static Struct readStruct(List<Field<?>> fields, int version, boolean flexible, ByteBuffer in, Spans spans) {
        Struct struct = new Struct();
        for (Field<?> field : fields) {
            if (field.tagged() || !field.versions().contains(version)) {
                fallBack(struct, field);
            } else {
                read(struct, field, version, flexible, in, spans);
            }
        }
        if (flexible) {
            readTags(fields, version, struct, in, spans);
        }
        return struct;
    }

    private static <T> void fallBack(Struct struct, Field<T> field) {
        struct.set(field.name(), field.fallback());
    }

    /** 읽은 값의 타입은 정의와 같음 - 이름과 타입을 함께 만들어서 (FieldName) */
    @SuppressWarnings("unchecked")
    private static <T> void read(Struct struct, Field<T> field, int version, boolean flexible, ByteBuffer in,
                                 Spans spans) {
        struct.set(field.name(), (T) readField(field, version, flexible, in, spans));
    }

    private static void readTags(List<Field<?>> fields, int version, Struct struct, ByteBuffer in, Spans spans) {
        int start = in.position();
        int span = spans.open("_tagged_fields", "tags", start);
        int count = Varints.readUnsigned(in);
        int prefix = in.position() - start;
        for (int i = 0; i < count; i++) {
            int tag = Varints.readUnsigned(in);
            int size = Varints.readUnsigned(in);
            if (size > in.remaining()) {
                throw new InvalidRequestException("tagged field " + tag + " larger than message");
            }
            fields.stream().filter(field -> field.tag() == tag && field.versions().contains(version)).findFirst()
                    .ifPresentOrElse(known -> read(struct, known, version, true, in, spans),
                            () -> skip(tag, size, in, spans));
        }
        spans.close(span, in.position(), prefix, count);
    }

    /** 모르는 태그 - 새 버전 클라이언트가 보낸 추가 정보 */
    private static void skip(int tag, int size, ByteBuffer in, Spans spans) {
        int span = spans.open("tag " + tag, "bytes", in.position());
        in.position(in.position() + size);
        spans.close(span, in.position(), 0, size + " bytes");
    }

    private static Object readField(Field<?> field, int version, boolean flexible, ByteBuffer in, Spans spans) {
        int start = in.position();
        int span = spans.open(field.name().toString(), field.label(), start);
        Object value;
        int prefix = 0;
        if (field.type().measured()) {
            int length = readLength(field.type(), flexible && !field.classic(), in);
            prefix = in.position() - start;
            value = length < 0 ? nullValue(field, version) : switch (field.type()) {
                case STRING -> readString(length, in);
                case RECORDS -> readRecords(length, in, spans);
                case ARRAY -> readArray(field, version, flexible, length, in, spans);
                default -> readBytes(field, length, in, spans);
            };
        } else if (field.type() == Type.STRUCT) {
            value = readStruct(field.children(), version, flexible, in, spans);
        } else {
            value = readScalar(field.type(), in);
        }
        spans.close(span, in.position(), prefix, value);
        return value;
    }

    /** @return null 이면 -1 */
    private static int readLength(Type type, boolean compact, ByteBuffer in) {
        if (compact) {
            return Varints.readUnsigned(in) - 1;
        }
        return type == Type.STRING ? in.getShort() : in.getInt();
    }

    private static String readString(int length, ByteBuffer in) {
        if (length > in.remaining()) {
            throw new BufferUnderflowException();
        }
        byte[] bytes = new byte[length];
        in.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static ByteBuffer readRecords(int length, ByteBuffer in, Spans spans) {
        int start = in.position();
        spans.records(in, Math.min(in.limit(), start + length));
        return slice(start, length, in);
    }

    private static ByteBuffer readBytes(Field<?> field, int length, ByteBuffer in, Spans spans) {
        int start = in.position();
        ByteBuffer bytes = slice(start, length, in);
        spans.bytes(field.name(), in.position(start), start + length);
        in.position(start + length);
        return bytes;
    }

    /** 복사 없이 in 의 일부 - 위치는 그 뒤로 */
    private static ByteBuffer slice(int start, int length, ByteBuffer in) {
        if (length > in.limit() - start) {
            throw new BufferUnderflowException();
        }
        in.position(start + length);
        return in.slice(start, length);
    }

    private static List<?> readArray(Field<?> field, int version, boolean flexible, int length, ByteBuffer in,
                                     Spans spans) {
        if (length > in.remaining()) {
            // 원소는 최소 1바이트 - 큰 길이로 메모리만 잡게 하는 요청 차단
            throw new InvalidRequestException("Tried to allocate a collection of size " + length
                    + ", but there are only " + in.remaining() + " bytes remaining.");
        }
        Type element = field.name().element();
        List<Object> items = new ArrayList<>(length);
        for (int i = 0; i < length; i++) {
            int start = in.position();
            int span = spans.openItem(i, element.label(), start);
            Object item;
            int prefix = 0;
            if (element == Type.STRING) {
                int size = readLength(Type.STRING, flexible, in);
                prefix = in.position() - start;
                item = size < 0 ? nullValue(field, version) : readString(size, in);
            } else if (element == Type.STRUCT) {
                item = readStruct(field.children(), version, flexible, in, spans);
            } else {
                item = readScalar(element, in);
            }
            items.add(item);
            spans.close(span, in.position(), prefix, item);
        }
        return items;
    }

    /** @return 정의가 허용한 null */
    private static <T> T nullValue(Field<?> field, int version) {
        if (!field.nullable().contains(version)) {
            throw new InvalidRequestException("non-nullable field " + field.name() + " was serialized as null");
        }
        return null;
    }

    private static Object readScalar(Type type, ByteBuffer in) {
        return switch (type) {
            case BOOL -> in.get() != 0;
            case INT8 -> in.get();
            case INT16 -> in.getShort();
            case UINT16 -> Short.toUnsignedInt(in.getShort());
            case INT32 -> in.getInt();
            case INT64 -> in.getLong();
            case UUID -> new UUID(in.getLong(), in.getLong());
            case STRING, BYTES, RECORDS, STRUCT, ARRAY -> throw new IllegalStateException(type.toString());
        };
    }

    private static void writeStruct(String owner, List<Field<?>> fields, int version, boolean flexible, Struct value,
                                    ByteWriter out) {
        checkNames(owner, fields, value);
        List<Field<?>> tagged = new ArrayList<>();
        for (Field<?> field : fields) {
            if (!field.versions().contains(version)) {
                continue; // 옛 버전에 없는 필드 - 조용히 생략 (ignorable)
            }
            Object item = value.has(field.name()) ? value.get(field.name()) : field.fallback();
            if (!field.tagged()) {
                writeField(field, version, flexible, item, out);
            } else if (!Objects.equals(item, field.fallback())) {
                tagged.add(field);
            }
        }
        if (flexible) {
            out.unsignedVarint(tagged.size());
            for (Field<?> field : tagged) {
                ByteWriter content = new ByteWriter();
                writeField(field, version, true, value.get(field.name()), content);
                out.unsignedVarint(field.tag());
                out.unsignedVarint(content.size());
                out.bytes(content.toByteArray());
            }
        }
    }

    /** 다른 메시지의 필드를 넣었으면 예외 */
    private static void checkNames(String owner, List<Field<?>> fields, Struct value) {
        for (FieldName<?> name : value.names()) {
            if (fields.stream().noneMatch(field -> field.name() == name)) {
                throw new IllegalArgumentException(owner + " 에 없는 필드: " + name);
            }
        }
    }

    private static void writeField(Field<?> field, int version, boolean flexible, Object value, ByteWriter out) {
        boolean compact = flexible && !field.classic();
        if (value == null && !field.nullable().contains(version)) {
            throw new IllegalArgumentException(field.name() + " v" + version + " 은 null 불가");
        }
        switch (field.type()) {
            case STRING -> writeString((String) value, compact, out);
            case BYTES, RECORDS -> {
                ByteBuffer bytes = (ByteBuffer) value;
                writeLength(field.type(), bytes == null ? -1 : bytes.remaining(), compact, out);
                if (bytes != null) {
                    out.bytes(bytes);
                }
            }
            case STRUCT -> writeStruct(field.name().toString(), field.children(), version, flexible, (Struct) value,
                    out);
            case ARRAY -> {
                List<?> items = (List<?>) value;
                writeLength(field.type(), items == null ? -1 : items.size(), compact, out);
                if (items != null) {
                    items.forEach(item -> writeItem(field, version, flexible, item, out));
                }
            }
            default -> writeScalar(field.type(), value, out);
        }
    }

    private static void writeItem(Field<?> field, int version, boolean flexible, Object item, ByteWriter out) {
        switch (field.name().element()) {
            case STRUCT -> writeStruct(field.name().toString(), field.children(), version, flexible, (Struct) item,
                    out);
            case STRING -> writeString((String) item, flexible, out);
            default -> writeScalar(field.name().element(), item, out);
        }
    }

    private static void writeString(String value, boolean compact, ByteWriter out) {
        byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        writeLength(Type.STRING, bytes == null ? -1 : bytes.length, compact, out);
        if (bytes != null) {
            out.bytes(bytes);
        }
    }

    /** @param length null 이면 -1 */
    private static void writeLength(Type type, int length, boolean compact, ByteWriter out) {
        if (compact) {
            out.unsignedVarint(length + 1);
        } else if (type == Type.STRING) {
            out.int16(length);
        } else {
            out.int32(length);
        }
    }

    private static void writeScalar(Type type, Object value, ByteWriter out) {
        switch (type) {
            case BOOL -> out.int8((Boolean) value ? 1 : 0);
            case INT8 -> out.int8((Byte) value);
            case INT16 -> out.int16((Short) value);
            case UINT16 -> out.int16((Integer) value);
            case INT32 -> out.int32((Integer) value);
            case INT64 -> out.int64((Long) value);
            case UUID -> {
                out.int64(((UUID) value).getMostSignificantBits());
                out.int64(((UUID) value).getLeastSignificantBits());
            }
            case STRING, BYTES, RECORDS, STRUCT, ARRAY -> throw new IllegalStateException(type.toString());
        }
    }
}
