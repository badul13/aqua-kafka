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

    private static Struct readStruct(List<Field> fields, int version, boolean flexible, ByteBuffer in, Spans spans) {
        Struct struct = new Struct();
        for (Field field : fields) {
            if (field.tag() >= 0 || !field.versions().contains(version)) {
                struct.set(field.name(), field.fallback());
            } else {
                struct.set(field.name(), readField(field, version, flexible, in, spans));
            }
        }
        if (flexible) {
            readTags(fields, version, struct, in, spans);
        }
        return struct;
    }

    private static void readTags(List<Field> fields, int version, Struct struct, ByteBuffer in, Spans spans) {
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
            Field known = null;
            for (Field field : fields) {
                if (field.tag() == tag && field.versions().contains(version)) {
                    known = field;
                }
            }
            if (known != null) {
                struct.set(known.name(), readField(known, version, true, in, spans));
            } else {
                // 모르는 태그 - 건너뜀, 새 버전 클라이언트가 보낸 추가 정보
                int unknown = spans.open("tag " + tag, "bytes", in.position());
                in.position(in.position() + size);
                spans.close(unknown, in.position(), 0, size + " bytes");
            }
        }
        spans.close(span, in.position(), prefix, count);
    }

    private static Object readField(Field field, int version, boolean flexible, ByteBuffer in, Spans spans) {
        int start = in.position();
        int span = spans.open(field.name(), field.label(), start);
        boolean compact = flexible && !field.classic();
        Object value;
        int prefix = 0;
        if (field.type() == Type.STRING) {
            int length = compact ? Varints.readUnsigned(in) - 1 : in.getShort();
            prefix = in.position() - start;
            value = readString(field, version, length, in);
        } else if (field.type() == Type.RECORDS) {
            int length = compact ? Varints.readUnsigned(in) - 1 : in.getInt();
            prefix = in.position() - start;
            value = readRecords(field, version, length, in, spans);
        } else if (field.type() == Type.STRUCT) {
            value = readStruct(field.children(), version, flexible, in, spans);
        } else if (field.type() == Type.ARRAY) {
            int length = compact ? Varints.readUnsigned(in) - 1 : in.getInt();
            prefix = in.position() - start;
            value = readArray(field, version, flexible, length, in, spans);
        } else {
            value = readScalar(field.type(), in);
        }
        spans.close(span, in.position(), prefix, value);
        return value;
    }

    private static String readString(Field field, int version, int length, ByteBuffer in) {
        if (length < 0) {
            return nullValue(field, version);
        }
        if (length > in.remaining()) {
            throw new BufferUnderflowException();
        }
        byte[] bytes = new byte[length];
        in.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static ByteBuffer readRecords(Field field, int version, int length, ByteBuffer in, Spans spans) {
        if (length < 0) {
            return nullValue(field, version);
        }
        int start = in.position();
        spans.records(in, Math.min(in.limit(), start + length));
        if (length > in.limit() - start) {
            throw new BufferUnderflowException();
        }
        in.position(start + length);
        return in.slice(start, length);
    }

    private static List<?> readArray(Field field, int version, boolean flexible, int length, ByteBuffer in,
                                     Spans spans) {
        if (length < 0) {
            return nullValue(field, version);
        }
        if (length > in.remaining()) {
            // 원소는 최소 1바이트 - 큰 길이로 메모리만 잡게 하는 요청 차단
            throw new InvalidRequestException("Tried to allocate a collection of size " + length
                    + ", but there are only " + in.remaining() + " bytes remaining.");
        }
        List<Object> items = new ArrayList<>(length);
        for (int i = 0; i < length; i++) {
            int span = spans.openItem(i, field.element() != null ? field.element().label() : "struct", in.position());
            Object item = field.element() != null ? readScalar(field.element(), in)
                    : readStruct(field.children(), version, flexible, in, spans);
            items.add(item);
            spans.close(span, in.position(), 0, item);
        }
        return items;
    }

    private static <T> T nullValue(Field field, int version) {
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
            case INT32 -> in.getInt();
            case INT64 -> in.getLong();
            case UUID -> new UUID(in.getLong(), in.getLong());
            case STRING, RECORDS, STRUCT, ARRAY -> throw new IllegalStateException(type.toString());
        };
    }

    private static void writeStruct(String owner, List<Field> fields, int version, boolean flexible, Struct value,
                                    ByteWriter out) {
        checkNames(owner, fields, value);
        List<Field> tagged = new ArrayList<>();
        for (Field field : fields) {
            if (!field.versions().contains(version)) {
                continue; // 옛 버전에 없는 필드 - 조용히 생략 (ignorable)
            }
            Object item = value.has(field.name()) ? value.get(field.name()) : field.fallback();
            if (field.tag() < 0) {
                writeField(field, version, flexible, item, out);
            } else if (!Objects.equals(item, field.fallback())) {
                tagged.add(field);
            }
        }
        if (flexible) {
            out.unsignedVarint(tagged.size());
            for (Field field : tagged) {
                ByteWriter content = new ByteWriter();
                writeField(field, version, true, value.get(field.name()), content);
                out.unsignedVarint(field.tag());
                out.unsignedVarint(content.size());
                out.bytes(content.toByteArray());
            }
        }
    }

    /** 필드 이름 오타 방지 - 정의에 없는 이름이면 예외 */
    private static void checkNames(String owner, List<Field> fields, Struct value) {
        for (String name : value.names()) {
            if (fields.stream().noneMatch(field -> field.name().equals(name))) {
                throw new IllegalArgumentException(owner + " 에 없는 필드: " + name);
            }
        }
    }

    private static void writeField(Field field, int version, boolean flexible, Object value, ByteWriter out) {
        boolean compact = flexible && !field.classic();
        if (value == null && !field.nullable().contains(version)) {
            throw new IllegalArgumentException(field.name() + " v" + version + " 은 null 불가");
        }
        if (field.type() == Type.STRING) {
            byte[] bytes = value == null ? null : ((String) value).getBytes(StandardCharsets.UTF_8);
            if (compact) {
                out.unsignedVarint(bytes == null ? 0 : bytes.length + 1);
            } else {
                out.int16(bytes == null ? -1 : bytes.length);
            }
            if (bytes != null) {
                out.bytes(bytes);
            }
        } else if (field.type() == Type.RECORDS) {
            ByteBuffer records = (ByteBuffer) value;
            if (compact) {
                out.unsignedVarint(records == null ? 0 : records.remaining() + 1);
            } else {
                out.int32(records == null ? -1 : records.remaining());
            }
            if (records != null) {
                out.bytes(records);
            }
        } else if (field.type() == Type.STRUCT) {
            writeStruct(field.name(), field.children(), version, flexible, (Struct) value, out);
        } else if (field.type() == Type.ARRAY) {
            List<?> items = (List<?>) value;
            if (compact) {
                out.unsignedVarint(items == null ? 0 : items.size() + 1);
            } else {
                out.int32(items == null ? -1 : items.size());
            }
            if (items != null) {
                for (Object item : items) {
                    if (field.element() != null) {
                        writeScalar(field.element(), item, out);
                    } else {
                        writeStruct(field.name(), field.children(), version, flexible, (Struct) item, out);
                    }
                }
            }
        } else {
            writeScalar(field.type(), value, out);
        }
    }

    private static void writeScalar(Type type, Object value, ByteWriter out) {
        switch (type) {
            case BOOL -> out.int8((Boolean) value ? 1 : 0);
            case INT8 -> out.int8((Byte) value);
            case INT16 -> out.int16((Short) value);
            case INT32 -> out.int32((Integer) value);
            case INT64 -> out.int64((Long) value);
            case UUID -> {
                out.int64(((UUID) value).getMostSignificantBits());
                out.int64(((UUID) value).getLeastSignificantBits());
            }
            case STRING, RECORDS, STRUCT, ARRAY -> throw new IllegalStateException(type.toString());
        }
    }
}
