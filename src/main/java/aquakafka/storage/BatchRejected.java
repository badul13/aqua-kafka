package aquakafka.storage;

import aquakafka.protocol.ErrorCode;

import java.util.List;

/** 저장하지 않은 배치 - 사유는 응답 코드로 */
public final class BatchRejected extends RuntimeException {

    /** @param index 배치 안에서 몇 번째 레코드인지 */
    public record RecordError(int index, String message) {
    }

    private final ErrorCode error;
    private final List<RecordError> recordErrors;

    public BatchRejected(ErrorCode error, String message) {
        this(error, message, List.of());
    }

    BatchRejected(ErrorCode error, String message, List<RecordError> recordErrors) {
        super(message);
        this.error = error;
        this.recordErrors = recordErrors;
    }

    public ErrorCode error() {
        return error;
    }

    /** 레코드 하나하나의 문제가 아니면 빈 목록 */
    public List<RecordError> recordErrors() {
        return recordErrors;
    }
}
