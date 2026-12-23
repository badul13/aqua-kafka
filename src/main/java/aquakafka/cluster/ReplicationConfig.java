package aquakafka.cluster;

/**
 * 파티션 사본의 기준 - 시간은 모두 밀리초
 *
 * @param defaultReplicas 개수를 정하지 않은 토픽의 사본 수 (default.replication.factor)
 * @param offsetsReplicas __consumer_offsets 의 사본 수 (offsets.topic.replication.factor)
 * @param minIsr          acks=all 인 쓰기를 받을 때 있어야 하는 최소 사본 수 (min.insync.replicas)
 * @param lagTimeMax      이만큼 리더를 따라잡지 못한 사본은 제외 (replica.lag.time.max.ms)
 * @param fetchWait       새 메시지가 없을 때 리더가 응답을 미루는 시간 (replica.fetch.wait.max.ms)
 * @param fetchBackoff    실패한 뒤 다시 가져오기까지 (replica.fetch.backoff.ms)
 */
public record ReplicationConfig(int defaultReplicas, int offsetsReplicas, int minIsr, int lagTimeMax, int fetchWait,
                                int fetchBackoff) {

    public static final int FETCH_WAIT = 500;
    public static final int FETCH_BACKOFF = 1000;

    /** Kafka 기본값 - __consumer_offsets 만 브로커 한 대에 맞춰 하나 */
    public static final ReplicationConfig DEFAULT =
            new ReplicationConfig(1, 1, 1, 30_000, FETCH_WAIT, FETCH_BACKOFF);
}
