package aquakafka.protocol;

import static aquakafka.protocol.FieldNames.ERROR_CODE;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * 메시지 값 - 필드 → 값, 넣지 않은 필드는 쓸 때 기본값
 * 정의에서 null 을 허용한 필드는 값도 null
 */
public final class Struct {

    private final Map<FieldName<?>, Object> values = new LinkedHashMap<>();

    public <T> Struct set(FieldName<T> name, T value) {
        values.put(name, value);
        return this;
    }

    /** 고른 필드만 옮긴 새 값 - 없는 필드는 생략 */
    public Struct only(FieldName<?>... names) {
        Struct copy = new Struct();
        for (FieldName<?> name : names) {
            if (has(name)) {
                copy.values.put(name, values.get(name));
            }
        }
        return copy;
    }

    public Struct error(ErrorCode error) {
        return set(ERROR_CODE, error.code());
    }

    public boolean has(FieldName<?> name) {
        return values.containsKey(name);
    }

    @SuppressWarnings("unchecked")
    <T> T get(FieldName<T> name) {
        return (T) values.get(name);
    }

    Set<FieldName<?>> names() {
        return values.keySet();
    }

    public String string(FieldName<String> name) {
        return get(name);
    }

    public boolean bool(FieldName<Boolean> name) {
        return get(name);
    }

    public int int8(FieldName<Byte> name) {
        return get(name);
    }

    public int int16(FieldName<Short> name) {
        return get(name);
    }

    public int int32(FieldName<Integer> name) {
        return get(name);
    }

    public long int64(FieldName<Long> name) {
        return get(name);
    }

    /** 요청 버퍼를 그대로 가리킴 */
    public ByteBuffer bytes(FieldName<ByteBuffer> name) {
        return get(name);
    }

    public UUID uuid(FieldName<UUID> name) {
        return get(name);
    }

    /** 구조체 하나 - 태그 필드라 보낸 쪽이 생략할 수 있음 */
    public Optional<Struct> struct(FieldName<Struct> name) {
        return Optional.ofNullable(get(name));
    }

    public List<Struct> structs(FieldName<List<Struct>> name) {
        return get(name);
    }

    public List<Integer> int32s(FieldName<List<Integer>> name) {
        return get(name);
    }

    public List<String> strings(FieldName<List<String>> name) {
        return get(name);
    }

    /** 응답 안 첫 번째 0 아닌 ErrorCode - 없으면 0 */
    public int firstError() {
        for (Map.Entry<FieldName<?>, Object> entry : values.entrySet()) {
            int code = 0;
            if (entry.getKey() == ERROR_CODE) {
                code = int16(ERROR_CODE);
            } else if (entry.getValue() instanceof List<?> list) {
                for (Object item : list) {
                    if (code == 0 && item instanceof Struct struct) {
                        code = struct.firstError();
                    }
                }
            }
            if (code != 0) {
                return code;
            }
        }
        return 0;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Struct struct && values.equals(struct.values);
    }

    @Override
    public int hashCode() {
        return values.hashCode();
    }

    @Override
    public String toString() {
        return values.toString();
    }
}
