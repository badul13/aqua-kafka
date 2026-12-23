package aquakafka.protocol;

/**
 * 메시지를 읽어 가는 쪽
 *
 * @param broker 사본을 채우는 브로커의 번호 - 소비자면 -1
 * @param epoch  그 브로커의 등록 번호 - 모르면 -1
 */
public record FetchSource(int broker, long epoch) {

    private static final int CONSUMER = -1;

    /** @param request Fetch 나 ListOffsets */
    public static FetchSource of(Struct request) {
        // Fetch v15 부터는 구조체 안에
        Struct state = request.struct("ReplicaState");
        if (state != null && state.int32("ReplicaId") != CONSUMER) {
            return new FetchSource(state.int32("ReplicaId"), state.int64("ReplicaEpoch"));
        }
        return new FetchSource(request.has("ReplicaId") ? request.int32("ReplicaId") : CONSUMER, -1);
    }

    public boolean follower() {
        return broker >= 0;
    }
}
