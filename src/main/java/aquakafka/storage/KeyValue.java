package aquakafka.storage;

import java.nio.ByteBuffer;

/** 레코드 하나의 내용 - 각각 null 가능, 값이 null 이면 그 키의 기록을 지운다는 뜻 */
public record KeyValue(ByteBuffer key, ByteBuffer value) {
}
