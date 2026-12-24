package aquakafka.protocol;

/** ListOffsets 의 시각 자리로 무엇을 찾는지 - 음수는 특별한 뜻 (ListOffsetsRequest) */
public enum OffsetSpec {
    LATEST(-1, 1),
    EARLIEST(-2, 1),
    MAX_TIMESTAMP(-3, 7),
    EARLIEST_LOCAL(-4, 8),
    LATEST_TIERED(-5, 9),
    EARLIEST_PENDING_UPLOAD(-6, 11),
    /** 적힌 시각 그대로 */
    AT_TIMESTAMP(0, 1),
    /** 정해지지 않은 음수 - 어느 버전에서도 쓸 수 없음 */
    UNKNOWN(Long.MIN_VALUE, Integer.MAX_VALUE);

    private final long timestamp;
    private final int minVersion;

    /** @param minVersion 이 값을 쓸 수 있는 첫 요청 버전 */
    OffsetSpec(long timestamp, int minVersion) {
        this.timestamp = timestamp;
        this.minVersion = minVersion;
    }

    public static OffsetSpec of(long timestamp) {
        if (timestamp >= 0) {
            return AT_TIMESTAMP;
        }
        for (OffsetSpec spec : values()) {
            if (spec.timestamp == timestamp) {
                return spec;
            }
        }
        return UNKNOWN;
    }

    public int minVersion() {
        return minVersion;
    }
}
