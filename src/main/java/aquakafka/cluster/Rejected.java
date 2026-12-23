package aquakafka.cluster;

import aquakafka.protocol.ErrorCode;

/** 토픽 생성 거절 사유 - error 는 응답 코드, 메시지는 응답에 그대로 */
public final class Rejected extends RuntimeException {

    private final ErrorCode error;

    Rejected(ErrorCode error, String message) {
        super(message);
        this.error = error;
    }

    public ErrorCode error() {
        return error;
    }
}
