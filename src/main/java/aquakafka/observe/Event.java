package aquakafka.observe;

import aquakafka.protocol.ApiNames;
import aquakafka.protocol.RequestHeader;

import java.nio.ByteBuffer;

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
     * @param line      되풀이된 요청이면 처음 것의 순번 - 화면에서 같은 줄
     * @param repeats   가만히 있는 소비자의 요청이 몇 번째 되풀이됐는지 - 새 소식이면 0
     * @param nanos     다 받은 뒤 응답을 만들기까지
     * @param response  거절했거나 클라이언트가 응답을 안 기다리면 빈 것
     * @param error     응답 안 첫 오류 코드
     * @param problem   거절 이유 - 응답했으면 null
     * @param narration 읽히는 말로 옮긴 요청과 응답
     */
    record Exchange(long seq, long line, int repeats, long at, int connection, Head head, long nanos,
                    Kept request, Kept response, int error, String problem, Narration narration) implements Event {
    }

    /**
     * 요청의 종류와 보낸 쪽
     *
     * @param apiKey        못 읽었으면 -1
     * @param correlationId 못 읽었으면 -1
     */
    record Head(int apiKey, String api, int version, int correlationId, String client) {

        /** 길이, 종류, 버전, 번호 */
        private static final int COMMON = 4 + 2 + 2 + 4;

        static Head of(RequestHeader header) {
            return new Head(header.api().key(), header.api().label(), header.version(), header.correlationId(),
                    header.clientId());
        }

        /** 해석하지 못한 요청 - 종류·버전·번호는 어느 요청이든 자리가 같아 거기까지만 읽음 */
        static Head of(byte[] request) {
            if (request.length < COMMON) {
                return new Head(-1, "?", -1, -1, "");
            }
            ByteBuffer in = ByteBuffer.wrap(request).position(4);
            int key = in.getShort();
            return new Head(key, ApiNames.of(key), in.getShort(), in.getInt(), "");
        }
    }

    /**
     * 보관한 메시지
     *
     * @param bytes 길이 4바이트 포함 전체 - 너무 크면 앞부분만
     * @param size  실제 크기
     */
    record Kept(byte[] bytes, int size) {

        static final Kept NOTHING = new Kept(new byte[0], 0);
    }
}
