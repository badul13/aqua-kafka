package aquakafka.group;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * 그룹의 지금 모습 - 화면용
 *
 * @param state      Kafka 가 부르는 이름
 * @param protocol   이번 세대가 파티션을 나눈 방식 - 멤버가 없으면 빈 문자열
 * @param leader     파티션을 나누는 멤버의 번호 - 없으면 빈 문자열
 * @param cause      마지막으로 다시 나누게 된 이유 - 없으면 null
 * @param causedBy   그 이유가 된 멤버의 번호 - 한 명이 아니면 null
 * @param waitUntil  다른 멤버를 기다리는 마감 시각 - 기다리는 중이 아니면 -1
 * @param offsets    커밋한 오프셋
 */
public record GroupInfo(String id, String state, String protocol, int generation, String leader, Cause cause,
                        String causedBy, long waitUntil, List<MemberInfo> members, List<Committed> offsets) {

    /**
     * @param instanceId     고정 멤버의 이름 - 없으면 null
     * @param ready          이번 단계에서 할 일을 마침 - 참가를 모으는 중이면 참가, 나누는 중이면 배정 요청
     * @param sessionTimeout 소식 없이 버틸 수 있는 시간
     * @param expiresAt      그때까지 소식이 없으면 빠지는 시각 - 응답을 기다리는 중이면 -1
     * @param assignment     맡은 파티션 - 리더가 만든 바이트 그대로
     */
    public record MemberInfo(String id, String instanceId, String clientId, String host, boolean ready,
                             int sessionTimeout, long expiresAt, ByteBuffer assignment) {
    }

    /** @param offset 다음에 읽을 오프셋 */
    public record Committed(String topic, int partition, long offset) {
    }
}
