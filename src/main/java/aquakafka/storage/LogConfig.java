package aquakafka.storage;

/**
 * 파일을 나누고 지우고 디스크로 내리는 기준
 *
 * @param segmentBytes         파일 하나의 최대 크기 (log.segment.bytes)
 * @param rollMillis           크기가 안 차도 나누는 시간 (log.roll.ms)
 * @param retentionBytes       파티션마다 남길 크기 - -1 이면 제한 없음 (log.retention.bytes)
 * @param retentionMillis      남길 시간 - -1 이면 제한 없음 (log.retention.ms)
 * @param retentionCheckMillis 지울 파일을 찾는 간격 (log.retention.check.interval.ms)
 * @param indexIntervalBytes   색인 항목 사이의 바이트 수 (log.index.interval.bytes)
 * @param flush                디스크까지 내리는 기준
 */
public record LogConfig(int segmentBytes, long rollMillis, long retentionBytes, long retentionMillis,
                        long retentionCheckMillis, int indexIntervalBytes, FlushConfig flush) {

    private static final long WEEK = 7 * 24 * 3_600_000L;

    /** Kafka 기본값 */
    public static final LogConfig DEFAULT = new LogConfig(1 << 30, WEEK, -1, WEEK, 300_000, 4096,
            FlushConfig.DEFAULT);

    /** 크기로도 시간으로도 지우지 않는 로그 */
    public LogConfig keepingAll(int segmentBytes) {
        return new LogConfig(segmentBytes, rollMillis, -1, -1, retentionCheckMillis, indexIntervalBytes, flush);
    }
}
