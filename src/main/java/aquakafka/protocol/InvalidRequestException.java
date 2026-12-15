package aquakafka.protocol;

/** 해석할 수 없거나 규칙에 어긋난 요청 */
public final class InvalidRequestException extends RuntimeException {

    public InvalidRequestException(String message) {
        super(message);
    }
}
