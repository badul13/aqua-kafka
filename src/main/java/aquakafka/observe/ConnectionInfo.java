package aquakafka.observe;

/**
 * 지금 열린 접속 - 화면용
 *
 * @param software ApiVersions 에 실려 온 라이브러리 이름과 버전 - 없으면 빈 문자열
 */
public record ConnectionInfo(int id, String remote, long openedAt, String client, String software, int requests) {
}
