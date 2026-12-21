package aquakafka.network;

import aquakafka.broker.ReadPosition;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** 접속 하나가 읽고 있는 자리들 - 처리 스레드가 쓰고 화면 스레드가 읽음 */
final class ReadPositions {

    /**
     * 다른 파티션만 계속 물으면 그만 읽는 것으로 보는 시간
     * 받아 둔 메시지가 남은 파티션을 잠시 빼고 묻는 클라이언트가 있어 바로 빼지 않음
     */
    static final long FORGET_NANOS = 10_000_000_000L;

    private record Place(String topic, int partition) {
    }

    private record Asked(ReadPosition position, long at) {
    }

    private final Map<Place, Asked> places = new ConcurrentHashMap<>();

    /** @param positions 요청 하나가 읽으려는 자리 전부 */
    void asked(List<ReadPosition> positions, long now) {
        for (ReadPosition position : positions) {
            places.put(new Place(position.topic(), position.partition()), new Asked(position, now));
        }
        places.values().removeIf(asked -> now - asked.at > FORGET_NANOS);
    }

    List<ReadPosition> all() {
        return places.values().stream().map(Asked::position).toList();
    }
}
