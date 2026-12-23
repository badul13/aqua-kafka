package aquakafka.protocol;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** 메시지 값 - 필드 이름 → 값, 넣지 않은 필드는 쓸 때 기본값 */
public final class Struct {

    private final Map<String, Object> values = new LinkedHashMap<>();

    public Struct set(String name, Object value) {
        values.put(name, value);
        return this;
    }

    /** 이름을 고른 필드만 옮긴 새 값 - 없는 필드는 생략 */
    public Struct only(String... names) {
        Struct copy = new Struct();
        for (String name : names) {
            if (has(name)) {
                copy.set(name, get(name));
            }
        }
        return copy;
    }

    public Struct error(ErrorCode error) {
        return set("ErrorCode", error.code());
    }

    public boolean has(String name) {
        return values.containsKey(name);
    }

    Object get(String name) {
        return values.get(name);
    }

    Iterable<String> names() {
        return values.keySet();
    }

    public String string(String name) {
        return (String) values.get(name);
    }

    public boolean bool(String name) {
        return (Boolean) values.get(name);
    }

    public int int16(String name) {
        return (Short) values.get(name);
    }

    public int int32(String name) {
        return (Integer) values.get(name);
    }

    public long int64(String name) {
        return (Long) values.get(name);
    }

    public int int8(String name) {
        return (Byte) values.get(name);
    }

    /** 레코드 배치들의 바이트 - 요청 버퍼를 그대로 가리킴 */
    public ByteBuffer records(String name) {
        return (ByteBuffer) values.get(name);
    }

    /** 요청 버퍼를 그대로 가리킴 */
    public ByteBuffer bytes(String name) {
        return (ByteBuffer) values.get(name);
    }

    public UUID uuid(String name) {
        return (UUID) values.get(name);
    }

    /** 구조체 하나 - 없으면 null */
    public Struct struct(String name) {
        return (Struct) values.get(name);
    }

    /** null 이면 null 배열 */
    @SuppressWarnings("unchecked")
    public List<Struct> structs(String name) {
        return (List<Struct>) values.get(name);
    }

    @SuppressWarnings("unchecked")
    public List<Integer> int32s(String name) {
        return (List<Integer>) values.get(name);
    }

    @SuppressWarnings("unchecked")
    public List<String> strings(String name) {
        return (List<String>) values.get(name);
    }

    /** 응답 안 첫 번째 0 아닌 ErrorCode - 없으면 0 */
    public int firstError() {
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            int code = 0;
            if (entry.getKey().equals("ErrorCode")) {
                code = (Short) entry.getValue();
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
