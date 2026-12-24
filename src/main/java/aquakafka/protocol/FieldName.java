package aquakafka.protocol;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;

/**
 * 필드의 이름과 값의 타입 - 잘못 적은 이름이나 다른 타입의 값은 컴파일되지 않음
 * 하나씩만 만들어 두고 같은 상수인지로 비교 (FieldNames)
 *
 * @param <T> 값의 자바 타입
 */
public final class FieldName<T> {

    private static final ByteBuffer NOTHING = ByteBuffer.allocate(0);

    private final String text;
    private final Type type;
    private final Type element;
    private final T zero;

    private FieldName(String text, Type type, Type element, T zero) {
        this.text = text;
        this.type = type;
        this.element = element;
        this.zero = zero;
    }

    private static <T> FieldName<T> scalar(String text, Type type, T zero) {
        return new FieldName<>(text, type, type, zero);
    }

    private static <E> FieldName<List<E>> list(String text, Type element) {
        return new FieldName<>(text, Type.ARRAY, element, List.of());
    }

    static FieldName<Boolean> bool(String text) {
        return scalar(text, Type.BOOL, false);
    }

    static FieldName<Byte> int8(String text) {
        return scalar(text, Type.INT8, (byte) 0);
    }

    static FieldName<Short> int16(String text) {
        return scalar(text, Type.INT16, (short) 0);
    }

    static FieldName<Integer> int32(String text) {
        return scalar(text, Type.INT32, 0);
    }

    static FieldName<Long> int64(String text) {
        return scalar(text, Type.INT64, 0L);
    }

    static FieldName<UUID> uuid(String text) {
        return scalar(text, Type.UUID, Uuids.ZERO);
    }

    static FieldName<String> string(String text) {
        return scalar(text, Type.STRING, "");
    }

    static FieldName<ByteBuffer> bytes(String text) {
        return scalar(text, Type.BYTES, NOTHING);
    }

    static FieldName<ByteBuffer> records(String text) {
        return scalar(text, Type.RECORDS, null);
    }

    static FieldName<Struct> struct(String text) {
        return scalar(text, Type.STRUCT, null);
    }

    static FieldName<List<Struct>> structs(String text) {
        return list(text, Type.STRUCT);
    }

    static FieldName<List<Integer>> int32s(String text) {
        return list(text, Type.INT32);
    }

    static FieldName<List<String>> strings(String text) {
        return list(text, Type.STRING);
    }

    static FieldName<List<UUID>> uuids(String text) {
        return list(text, Type.UUID);
    }

    Type type() {
        return type;
    }

    /** 배열이면 원소의 타입 */
    Type element() {
        return element;
    }

    /** 정의에 default 가 없을 때의 값 */
    T zero() {
        return zero;
    }

    /** 정의에 적힌 이름 */
    @Override
    public String toString() {
        return text;
    }
}
