package aquakafka.protocol;

import java.util.List;

/**
 * 메시지 필드 하나 - 공식 메시지 정의(JSON)의 fields 항목과 1:1
 *
 * @param versions  이 필드가 있는 버전
 * @param nullable  null 을 허용하는 버전
 * @param tag       태그 번호 - 일반 필드면 -1, 태그 필드는 본문 끝 태그 구역에 기본값이 아닐 때만
 * @param fallback  그 버전에 필드가 없을 때의 값
 * @param classic   flexible 버전에서도 옛 2바이트 길이 유지 - 요청 헤더의 ClientId 하나뿐
 * @param element   기본 타입 배열의 원소 - 아니면 null
 * @param children  구조체 또는 구조체 배열 원소의 필드 - 아니면 빈 목록
 */
public record Field(String name, Type type, Versions versions, Versions nullable, int tag, Object fallback,
                    boolean classic, Type element, List<Field> children) {

    public static Field field(String name, Type type, String versions) {
        return new Field(name, type, Versions.of(versions), Versions.NONE, -1, type.zero(), false, null, List.of());
    }

    /** 구조체 하나 - 정의에 태그 필드로만 나옴, null 이면 생략 */
    public static Field struct(String name, String versions, Field... children) {
        return new Field(name, Type.STRUCT, Versions.of(versions), Versions.NONE, -1, null, false, null,
                List.of(children));
    }

    /** 구조체 배열 */
    public static Field array(String name, String versions, Field... children) {
        return new Field(name, Type.ARRAY, Versions.of(versions), Versions.NONE, -1, List.of(), false, null,
                List.of(children));
    }

    /** 기본 타입 배열 */
    public static Field arrayOf(String name, Type element, String versions) {
        return new Field(name, Type.ARRAY, Versions.of(versions), Versions.NONE, -1, List.of(), false, element,
                List.of());
    }

    public Field nullable(String versions) {
        return new Field(name, type, this.versions, Versions.of(versions), tag, fallback, classic, element, children);
    }

    public Field fallback(Object value) {
        return new Field(name, type, versions, nullable, tag, value, classic, element, children);
    }

    public Field tagged(int number) {
        return new Field(name, type, versions, nullable, number, fallback, classic, element, children);
    }

    public Field keepClassic() {
        return new Field(name, type, versions, nullable, tag, fallback, true, element, children);
    }

    /** 화면 표기 - []int32, []struct */
    public String label() {
        return type != Type.ARRAY ? type.label() : "[]" + (element != null ? element.label() : "struct");
    }
}
