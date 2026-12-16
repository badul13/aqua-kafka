package aquakafka.observe;

import aquakafka.protocol.Api;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.Batches;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RecorderTest {

    private final Recorder recorder = new Recorder();

    private void fetched(int connection, ByteBuffer records) {
        Struct request = new Struct().set("Topics", List.of(new Struct().set("Topic", "t").set("TopicId", Uuids.ZERO)
                .set("Partitions", List.of(new Struct().set("Partition", 0).set("FetchOffset", 0L)))));
        Struct response = new Struct().set("ErrorCode", (short) 0).set("Responses", List.of(new Struct()
                .set("Topic", "t").set("TopicId", Uuids.ZERO).set("Partitions", List.of(new Struct()
                        .set("PartitionIndex", 0).set("ErrorCode", (short) 0).set("Records", records)))));
        recorder.exchanged(connection, 0, 0, new RequestHeader(Api.FETCH, 12, 1, "c"), request, response,
                new byte[0], new byte[0], id -> null);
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
                        .map(one -> one.connection() + ":" + one.emptyFetches() + " " + one.narration().answer())
                        .toList());
        assertEquals(6, recorder.exchanges());
    }
}
