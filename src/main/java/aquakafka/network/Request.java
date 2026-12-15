package aquakafka.network;

import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;

/**
 * 처리 스레드로 넘기는 요청
 *
 * @param body       모르는 버전의 ApiVersions 면 null
 * @param frame      길이 4바이트 포함 전체 바이트
 * @param receivedAt 다 받은 시각 - epoch ms
 * @param started    다 받은 시각 - nanoTime
 */
record Request(Processor processor, Connection connection, RequestHeader header, Struct body, byte[] frame,
               long receivedAt, long started) {

    /** 처리 스레드 하나를 끝내는 표시 */
    static final Request SHUTDOWN = new Request(null, null, null, null, null, 0, 0);
}
