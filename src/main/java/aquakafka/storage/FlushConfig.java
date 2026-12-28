package aquakafka.storage;

/**
 * 쓴 메시지를 디스크까지 내리는 기준 - 파일이 다 찼을 때와 정상 종료할 때는 기준과 상관없이 내림
 *
 * @param messages    파티션에 이만큼 쌓이면 응답하기 전에 (log.flush.interval.messages)
 * @param millis      마지막으로 내린 뒤 이만큼 지나면 (log.flush.interval.ms)
 * @param checkMillis 지났는지 확인하는 간격 (log.flush.scheduler.interval.ms)
 */
public record FlushConfig(long messages, long millis, long checkMillis) {

    public static final long NEVER = Long.MAX_VALUE;

    /** Kafka 기본값 - 언제 내릴지는 OS 에 맡김 */
    public static final FlushConfig DEFAULT = new FlushConfig(NEVER, NEVER, NEVER);
}
