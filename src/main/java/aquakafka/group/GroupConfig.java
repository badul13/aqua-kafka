package aquakafka.group;

/**
 * 컨슈머 그룹의 기준
 *
 * @param offsetsPartitions  __consumer_offsets 의 파티션 수 (offsets.topic.num.partitions)
 * @param initialDelay       빈 그룹에 첫 멤버가 온 뒤 다른 멤버를 더 기다리는 시간 (group.initial.rebalance.delay.ms)
 * @param minSessionTimeout  멤버가 정할 수 있는 가장 짧은 세션 시간 (group.min.session.timeout.ms)
 * @param maxSessionTimeout  가장 긴 세션 시간 (group.max.session.timeout.ms)
 * @param maxSize            그룹 하나의 최대 멤버 수 (group.max.size)
 * @param offsetsRetention   쓰지 않는 오프셋을 남길 시간 (offsets.retention.minutes)
 * @param offsetsCheck       지울 오프셋을 찾는 간격 (offsets.retention.check.interval.ms)
 */
public record GroupConfig(int offsetsPartitions, int initialDelay, int minSessionTimeout, int maxSessionTimeout,
                          int maxSize, long offsetsRetention, long offsetsCheck) {

    /** Kafka 기본값 */
    public static final GroupConfig DEFAULT =
            new GroupConfig(50, 3000, 6000, 1_800_000, Integer.MAX_VALUE, 7 * 24 * 3_600_000L, 600_000);
}
