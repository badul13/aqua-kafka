package aquakafka.protocol;

import java.util.List;

/**
 * 메시지 한 종류의 정의
 *
 * @param flexible 태그 필드와 짧은 길이 표기(compact)를 쓰는 버전
 */
public record Schema(String name, Versions flexible, List<Field<?>> fields) {

    public static Schema of(String name, String flexible, Field<?>... fields) {
        return new Schema(name, Versions.of(flexible), List.of(fields));
    }
}
