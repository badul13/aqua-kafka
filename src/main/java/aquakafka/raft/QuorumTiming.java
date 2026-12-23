package aquakafka.raft;

/**
 * 선거의 시간 기준 - 모두 밀리초
 *
 * @param election 표를 기다리는 시간 (controller.quorum.election.timeout.ms)
 * @param fetch    리더와 이만큼 못 만나면 새 선거 (controller.quorum.fetch.timeout.ms)
 * @param request  응답 하나를 기다리는 시간 (controller.quorum.request.timeout.ms)
 */
public record QuorumTiming(int election, int fetch, int request) {

    /** Kafka 기본값 */
    public static final QuorumTiming DEFAULT = new QuorumTiming(1000, 2000, 2000);
}
