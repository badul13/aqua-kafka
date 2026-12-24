package aquakafka.protocol;

/** 필드 타입 - label 은 메시지 정의의 표기 그대로 */
public enum Type {
    BOOL("bool"),
    INT8("int8"),
    INT16("int16"),
    /** 포트 번호 */
    UINT16("uint16"),
    INT32("int32"),
    INT64("int64"),
    UUID("uuid"),
    STRING("string"),
    BYTES("bytes"),
    RECORDS("records"),
    STRUCT("struct"),
    ARRAY("array");

    private final String label;

    Type(String label) {
        this.label = label;
    }

    public String label() {
        return label;
    }

    /** 앞에 길이를 적는 타입 */
    boolean measured() {
        return this == STRING || this == BYTES || this == RECORDS || this == ARRAY;
    }
}
