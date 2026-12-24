package aquakafka.cluster;

import java.util.List;

/**
 * 화면에 보이는 클러스터
 *
 * @param controller 지금 일하는 컨트롤러 - 모르면 -1
 * @param brokers    번호순, 아직 켠 적 없는 것까지
 * @param changes    오래된 것부터
 */
public record ClusterInfo(int controller, List<BrokerInfo> brokers, List<ClusterHistory.Change> changes) {

    public enum State {
        ON,
        /** 끄기 전에 맡은 것을 넘기는 중 */
        LEAVING,
        OFF
    }

    public record BrokerInfo(int id, String host, int port, State state) {
    }
}
