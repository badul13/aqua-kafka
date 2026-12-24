package aquakafka.protocol;

import java.util.List;

/**
 * 메시지 필드 하나 - 공식 메시지 정의(JSON)의 fields 항목과 1:1
 *
 * @param type     적는 방식 - 이름의 타입과 같고, 포트 번호만 2바이트로 줄임
 * @param versions 이 필드가 있는 버전
 * @param nullable null 을 허용하는 버전
 * @param tag      태그 번호 - 일반 필드면 -1, 태그 필드는 본문 끝 태그 구역에 기본값이 아닐 때만
 * @param fallback 그 버전에 필드가 없을 때의 값
 * @param classic  flexible 버전에서도 옛 2바이트 길이 유지 - 요청 헤더의 ClientId 하나뿐
 * @param children 구조체 또는 구조체 배열 원소의 필드 - 아니면 빈 목록
 */
public record Field<T>(FieldName<T> name, Type type, Versions versions, Versions nullable, int tag, T fallback,
                       boolean classic, List<Field<?>> children) {

    private static final int UNTAGGED = -1;

    private static <T> Field<T> of(FieldName<T> name, String versions, Field<?>... children) {
        return new Field<>(name, name.type(), Versions.of(versions), Versions.NONE, UNTAGGED, name.zero(), false,
                List.of(children));
    }

    /** 기본 타입 하나 또는 그 배열 */
    public static <T> Field<T> field(FieldName<T> name, String versions) {
        return of(name, versions);
    }

    /** 구조체 하나 - 정의에 태그 필드로만 나옴, null 이면 생략 */
    public static Field<Struct> struct(FieldName<Struct> name, String versions, Field<?>... children) {
        return of(name, versions, children);
    }

    /** 구조체 배열 */
    public static Field<List<Struct>> array(FieldName<List<Struct>> name, String versions, Field<?>... children) {
        return of(name, versions, children);
    }

    /** 정의에 uint16 으로 적힌 포트 번호 */
    public static Field<Integer> uint16(FieldName<Integer> name, String versions) {
        return new Field<>(name, Type.UINT16, Versions.of(versions), Versions.NONE, UNTAGGED, name.zero(), false,
                List.of());
    }

    public Field<T> nullable(String versions) {
        return new Field<>(name, type, this.versions, Versions.of(versions), tag, fallback, classic, children);
    }

    public Field<T> fallback(T value) {
        return new Field<>(name, type, versions, nullable, tag, value, classic, children);
    }

    public Field<T> tagged(int number) {
        return new Field<>(name, type, versions, nullable, number, fallback, classic, children);
    }

    public Field<T> keepClassic() {
        return new Field<>(name, type, versions, nullable, tag, fallback, true, children);
    }

    boolean tagged() {
        return tag != UNTAGGED;
    }

    /** 화면 표기 - []int32, []struct */
    public String label() {
        return type == Type.ARRAY ? "[]" + name.element().label() : type.label();
    }
}
