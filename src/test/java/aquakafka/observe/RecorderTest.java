package aquakafka.observe;

import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.Batches;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

class RecorderTest {

    private final Recorder recorder = new Recorder();
    private int sent;

    private void fetched(int connection, ByteBuffer records) {
        Struct request = new Struct().set(TOPICS, List.of(new Struct().set(TOPIC, "t").set(TOPIC_ID, Uuids.ZERO)
                .set(PARTITIONS, List.of(new Struct().set(PARTITION, 0).set(FETCH_OFFSET, 0L)))));
        Struct response = new Struct().set(ERROR_CODE, (short) 0).set(RESPONSES, List.of(new Struct()
                .set(TOPIC, "t").set(TOPIC_ID, Uuids.ZERO).set(PARTITIONS, List.of(new Struct()
                        .set(PARTITION_INDEX, 0).set(ERROR_CODE, (short) 0).set(RECORDS, records)))));
        recorder.exchanged(connection, 0, 0, new RequestHeader(Api.FETCH, 12, 1, "c"), request, response,
                new byte[0], new byte[0], id -> Optional.empty());
    }

    @Test
    void 이어진_빈_읽기는_마지막_하나만() throws InterruptedException {
        ByteBuffer empty = ByteBuffer.allocate(0);
        fetched(1, empty);
        fetched(2, empty);
        fetched(1, empty);
        fetched(1, empty);
        fetched(1, Batches.of(1, "a", "b"));
        fetched(1, empty);
        assertEquals(List.of("2:1 새 메시지 없음", "1:3 새 메시지 없음", "1:0 2개 · 파티션 0 · 오프셋 0~1", "1:1 새 메시지 없음"),
                recorder.after(0, 0).stream().map(Event.Exchange.class::cast)
                        .map(one -> one.connection() + ":" + one.repeats() + " " + one.narration().answer())
                        .toList());
        assertEquals(6, recorder.exchanges());
    }

    /** @param body 요청 바이트의 번호 뒤 */
    private void sent(Api api, String body, ErrorCode error) {
        Struct request = new Struct().set(GROUP_ID, "g").set(TOPICS, List.of(new Struct().set(NAME, "t")
                .set(TOPIC_ID, Uuids.ZERO).set(PARTITIONS, List.of(new Struct().set(PARTITION_INDEX, 0)
                        .set(COMMITTED_OFFSET, 1L)))));
        Struct response = api == Api.HEARTBEAT ? new Struct().error(error)
                : new Struct().set(TOPICS, List.of(new Struct().set(NAME, "t").set(PARTITIONS,
                        List.of(new Struct().set(PARTITION_INDEX, 0).error(error)))));
        // 앞 12바이트 - 길이, 종류, 버전, 요청마다 다른 번호
        byte[] bytes = ("####AAVV" + String.format("%04d", ++sent) + body).getBytes(StandardCharsets.US_ASCII);
        recorder.exchanged(1, 0, 0, new RequestHeader(api, 4, sent, "c"), request, response, bytes, new byte[0],
                id -> Optional.empty());
    }

    @Test
    void 가만히_있는_소비자의_요청은_종류마다_마지막_하나만() throws InterruptedException {
        sent(Api.OFFSET_COMMIT, "one", ErrorCode.NONE);
        for (int i = 0; i < 3; i++) {
            sent(Api.HEARTBEAT, "g1", ErrorCode.NONE);
            sent(Api.OFFSET_COMMIT, "one", ErrorCode.NONE);
        }
        sent(Api.HEARTBEAT, "g1", ErrorCode.REBALANCE_IN_PROGRESS);
        sent(Api.HEARTBEAT, "g2", ErrorCode.NONE);
        sent(Api.OFFSET_COMMIT, "two", ErrorCode.NONE);
        // 첫 줄 번호 : 이어진 수
        assertEquals(List.of("1:0 파티션 0 · 오프셋 1", "2:3 정상", "3:3 지난번과 같음",
                        "8:0 다시 나누는 중 · 재참가 필요", "9:1 정상", "10:0 파티션 0 · 오프셋 1"),
                recorder.after(0, 0).stream().map(Event.Exchange.class::cast)
                        .map(one -> one.line() + ":" + one.repeats() + " " + one.narration().answer())
                        .toList());
        assertEquals(10, recorder.exchanges());
    }
}
