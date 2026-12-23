package aquakafka.raft;

/** 그 사이에 다른 브로커가 리더가 됨 */
public final class NotLeaderException extends RuntimeException {

    public NotLeaderException() {
        super("The active controller appears to be another node");
    }
}
