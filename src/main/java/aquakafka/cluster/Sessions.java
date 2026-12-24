package aquakafka.cluster;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** 켜진 브로커의 마지막 소식 - 언제 왔고, 그때 어디까지 반영했는지 (BrokerHeartbeatManager) */
final class Sessions {

    private static final long UNKNOWN = -1;

    private static final class Session {
        private long contact;
        private long applied = UNKNOWN;
        /** 맡은 것을 모두 넘긴 기록의 자리 */
        private long handover = UNKNOWN;
    }

    private final long timeout;
    private final Map<Integer, Session> sessions = new HashMap<>();

    /** @param timeout 이만큼 소식이 없으면 꺼진 것으로 - 밀리초 */
    Sessions(int timeout) {
        this.timeout = TimeUnit.MILLISECONDS.toNanos(timeout);
    }

    /** 새 컨트롤러는 누가 언제 소식을 보냈는지 모름 - 켜져 있던 브로커를 지금부터 다시 */
    void restart(Collection<ClusterImage.Member> members) {
        sessions.clear();
        members.stream().filter(member -> !member.fenced()).forEach(member -> touch(member.id(), UNKNOWN));
    }

    /** @param applied 그 브로커가 반영을 마친 메타데이터의 자리 */
    void touch(int broker, long applied) {
        Session session = sessions.computeIfAbsent(broker, id -> new Session());
        session.contact = System.nanoTime();
        session.applied = applied;
    }

    void end(int broker) {
        sessions.remove(broker);
    }

    boolean silent(int broker) {
        Session session = sessions.get(broker);
        return session == null || System.nanoTime() - session.contact > timeout;
    }

    /** 끄려는 브로커가 맡은 것을 모두 넘김 - 처음 한 번만 */
    void handOver(int broker, long offset) {
        Session session = sessions.get(broker);
        if (session.handover == UNKNOWN) {
            session.handover = offset;
        }
    }

    /** 나머지 모두가 새 리더를 앎 - 이제 꺼져도 옛 리더를 찾는 브로커 없음 (lowestActiveOffset) */
    boolean handedOver(int broker, Collection<ClusterImage.Member> members) {
        long handover = sessions.get(broker).handover;
        return members.stream().filter(ClusterImage.Member::active).map(member -> sessions.get(member.id()))
                .allMatch(session -> session != null && session.applied >= handover);
    }
}
