package aquakafka.group;

import java.util.UUID;

/**
 * 그룹이 어디까지 읽었는지 (OffsetAndMetadata)
 *
 * @param offset      다음에 읽을 오프셋
 * @param leaderEpoch 마지막으로 읽은 메시지의 리더 교체 횟수 - 모르면 -1
 * @param metadata    클라이언트가 붙인 메모
 * @param expiresAt   클라이언트가 정한 만료 시각 - 안 정했으면 -1
 * @param topicId     커밋할 때의 토픽 번호 - 적히지 않은 옛 기록이면 0
 */
record CommittedOffset(long offset, int leaderEpoch, String metadata, long committedAt, long expiresAt,
                       UUID topicId) {
}
