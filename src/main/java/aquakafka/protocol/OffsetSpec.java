package aquakafka.protocol;

/** ListOffsets 의 시각 자리에 들어오는 특별한 값 (ListOffsetsRequest) */
public enum OffsetSpec {
    LATEST(-1, 1),
    EARLIEST(-2, 1),
    MAX_TIMESTAMP(-3, 7),
    EARLIEST_LOCAL(-4, 8),
    LATEST_TIERED(-5, 9),
    EARLIEST_PENDING_UPLOAD(-6, 11);

    private final long timestamp;
    private final int minVersion;

    /** @param minVersion 이 값을 쓸 수 있는 첫 요청 버전 */
    OffsetSpec(long timestamp, int minVersion) {
        this.timestamp = timestamp;
        this.minVersion = minVersion;
    }

    /** 특별한 값이 아니면 null */
    public static OffsetSpec of(long timestamp) {
        for (OffsetSpec spec : values()) {
            if (spec.timestamp == timestamp) {
                return spec;
            }
        }
        return null;
    }

    public int minVersion() {
        return minVersion;
    }
}
