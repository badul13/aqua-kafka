package aquakafka.observe;

import aquakafka.broker.ReadPosition;

import java.util.List;

/**
 * 지금 열린 접속 - 화면용
 *
 * @param software ApiVersions 에 실려 온 라이브러리 이름과 버전 - 없으면 빈 문자열
 * @param member   이 접속으로 하트비트를 보내는 그룹 멤버의 번호 - 없으면 빈 문자열
 * @param reads    읽고 있는 파티션마다 하나
 */
public record ConnectionInfo(int id, String remote, long openedAt, String client, String software, String member,
                             int requests, List<ReadPosition> reads) {
}
