package aquakafka.observe;

/** 화면으로 보내는 사건 - seq 는 화면이 이어 붙일 때 쓰는 순번 */
public sealed interface Event {

    long seq();

    long at();

    int connection();

    record Opened(long seq, long at, int connection, String remote) implements Event {
    }

    /** @param reason 서버가 닫은 이유 - 상대가 닫았으면 null */
    record Closed(long seq, long at, int connection, String reason) implements Event {
    }

    /**
     * 요청 하나와 응답
     *
     * @param apiKey        못 읽었으면 -1
     * @param correlationId 못 읽었으면 -1
     * @param nanos         다 받은 뒤 응답을 만들기까지
     * @param request       길이 4바이트 포함 전체 바이트 - 너무 크면 앞부분만
     * @param requestSize   실제 크기
     * @param response      거절했으면 null, 클라이언트가 응답을 안 기다리면 빈 배열
     * @param error         응답 안 첫 오류 코드
     * @param problem       거절 이유 - 응답했으면 null
     * @param emptyFetches  이 접속이 새 메시지 없이 끝난 Fetch 를 잇달아 몇 번째 보냈는지 - 아니면 0
     * @param narration     읽히는 말로 옮긴 요청과 응답
     */
    record Exchange(long seq, long at, int connection, int apiKey, String api, int version, int correlationId,
                    String client, long nanos, byte[] request, int requestSize, byte[] response, int responseSize,
                    int error, String problem, int emptyFetches, Narration narration) implements Event {
    }
}
