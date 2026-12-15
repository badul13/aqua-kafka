package aquakafka.protocol;

/** 응답 오류 코드 - 번호는 Errors.java 그대로, 지금 내보내는 것만 */
public enum ErrorCode {
    UNKNOWN_SERVER_ERROR(-1),
    NONE(0),
    UNKNOWN_TOPIC_OR_PARTITION(3),
    INVALID_TOPIC_EXCEPTION(17),
    UNSUPPORTED_VERSION(35),
    TOPIC_ALREADY_EXISTS(36),
    INVALID_PARTITIONS(37),
    INVALID_REPLICATION_FACTOR(38),
    INVALID_REPLICA_ASSIGNMENT(39),
    INVALID_CONFIG(40),
    INVALID_REQUEST(42),
    POLICY_VIOLATION(44),
    UNKNOWN_TOPIC_ID(100);

    private final short code;

    ErrorCode(int code) {
        this.code = (short) code;
    }

    public short code() {
        return code;
    }

    /** 모르는 번호면 null */
    public static ErrorCode of(int code) {
        for (ErrorCode error : values()) {
            if (error.code == code) {
                return error;
            }
        }
        return null;
    }
}
