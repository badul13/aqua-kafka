package aquakafka.broker;

import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.Batches;
import aquakafka.storage.LogConfig;
import aquakafka.storage.MetadataLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 쓰기와 읽기의 이어짐 - 응답 모양 하나하나는 tools/compare 로 Kafka 와 대조 */
@Timeout(20)
class MessagesTest {

    private static final int FOREVER = 600_000;

    @TempDir
    private Path data;
    private LogConfig config = LogConfig.DEFAULT;
    private Topics topics;
    private Broker broker;

    @BeforeEach
    void open() throws IOException {
        MetadataLog metadata = MetadataLog.open(data);
        topics = new Topics(1, 2, metadata, config);
        broker = new Broker(new Broker.Config(1, "cluster", "localhost", 9092, true), topics, metadata,
                GroupConfig.DEFAULT);
        if (!topics.contains("t")) {
            topics.create("t", 2);
        }
    }

    @AfterEach
    void close() {
        topics.close();
    }

    private CompletableFuture<Struct> send(Api api, int version, Struct body) {
        return broker.handle(new RequestHeader(api, version, 1, "c"), body, "/127.0.0.1", positions -> { });
    }

    private Struct produce(int partition, ByteBuffer records) {
        return send(Api.PRODUCE, 12, new Struct().set("Acks", (short) 1).set("TimeoutMs", 1000)
                .set("TopicData", List.of(new Struct().set("Name", "t").set("TopicId", Uuids.ZERO)
                        .set("PartitionData", List.of(new Struct().set("Index", partition).set("Records", records))))))
                .join().structs("Responses").getFirst().structs("PartitionResponses").getFirst();
    }

    private CompletableFuture<Struct> fetch(int maxWait, int minBytes, long... offsets) {
        List<Struct> partitions = IntStream.range(0, offsets.length)
                .mapToObj(i -> new Struct().set("Partition", i).set("CurrentLeaderEpoch", -1)
                        .set("FetchOffset", offsets[i]).set("PartitionMaxBytes", 1 << 20)).toList();
        return send(Api.FETCH, 12, new Struct().set("MaxWaitMs", maxWait).set("MinBytes", minBytes)
                .set("MaxBytes", 1 << 20).set("IsolationLevel", (byte) 0).set("SessionId", 0).set("SessionEpoch", -1)
                .set("Topics", List.of(new Struct().set("Topic", "t").set("TopicId", Uuids.ZERO)
                        .set("Partitions", partitions))));
    }

    private static List<Integer> sizes(Struct response) {
        return response.structs("Responses").getFirst().structs("Partitions").stream()
                .map(partition -> partition.records("Records").remaining()).toList();
    }

    @Test
    void 기다리던_읽기는_새_메시지가_오면_끝남() {
        CompletableFuture<Struct> waiting = fetch(FOREVER, 1, 0, 0);
        assertFalse(waiting.isDone());
        ByteBuffer batch = Batches.of(1, "hello");
        assertEquals(0L, produce(1, batch).int64("BaseOffset"));
        assertEquals(List.of(0, batch.capacity()), sizes(waiting.join()));
    }

    @Test
    void 최소_크기는_파티션을_합쳐서() {
        ByteBuffer batch = Batches.of(1, "hello");
        CompletableFuture<Struct> waiting = fetch(FOREVER, batch.capacity() * 3, 0, 0);
        produce(0, batch);
        produce(0, batch);
        assertFalse(waiting.isDone());
        produce(1, batch);
        assertEquals(List.of(batch.capacity() * 2, batch.capacity()), sizes(waiting.join()));
    }

    @Test
    void 제한_시간이_지나면_있는_만큼() {
        long started = System.nanoTime();
        assertEquals(List.of(0), sizes(fetch(200, 1, 0).join()));
        assertTrue(System.nanoTime() - started >= 190_000_000);
    }

    @Test
    void 끝을_넘어간_오프셋은_기다리지_않음() {
        Struct partition = fetch(FOREVER, 1, 5).join().structs("Responses").getFirst()
                .structs("Partitions").getFirst();
        assertEquals(ErrorCode.OFFSET_OUT_OF_RANGE.code(), (short) partition.int16("ErrorCode"));
    }

    @Test
    void 재시작_후에도_같은_메시지() throws IOException {
        ByteBuffer batch = Batches.of(1, "hello", "world");
        produce(0, batch);
        topics.close();
        open();
        ByteBuffer read = fetch(0, 1, 0).join().structs("Responses").getFirst().structs("Partitions").getFirst()
                .records("Records");
        assertEquals(batch.slice(21, batch.capacity() - 21), read.slice(21, read.remaining() - 21));
        assertEquals(2L, produce(0, batch).int64("BaseOffset"));
    }

    @Test
    void 대소문자만_다른_토픽은_폴더가_겹칠_때만_거절() {
        boolean shared = data.resolve("a").equals(data.resolve("A"));
        if (shared) {
            assertThrows(Topic.Rejected.class, () -> topics.create("T", 1));
        } else {
            topics.create("T", 1);
        }
        assertEquals(shared ? List.of("t") : List.of("T", "t"), topics.all().stream().map(Topic::name).toList());
    }

    @Test
    void 발급한_프로듀서_번호는_매번_다름() {
        Struct request = new Struct().set("TransactionalId", null).set("ProducerId", -1L)
                .set("ProducerEpoch", (short) -1);
        long[] ids = new long[3];
        Arrays.setAll(ids, i -> send(Api.INIT_PRODUCER_ID, 4, request).join().int64("ProducerId"));
        assertEquals(3, Arrays.stream(ids).distinct().count());
    }

    @Test
    void 읽던_파일이_차면_최소_크기를_더_기다리지_않음() throws IOException {
        ByteBuffer batch = Batches.of(1, "hello");
        topics.close();
        config = new LogConfig(batch.capacity() * 2, 1000, -1, -1, 300_000, 4096);
        open();
        produce(0, batch);
        CompletableFuture<Struct> waiting = fetch(FOREVER, 1 << 20, 0);
        produce(0, batch);
        assertFalse(waiting.isDone());
        produce(0, batch);
        assertEquals(List.of(batch.capacity() * 2), sizes(waiting.join()));
    }

    @Test
    void 정상_종료_표시는_쓰는_동안에는_없음() throws IOException {
        Path marker = data.resolve(".kafka_cleanshutdown");
        assertFalse(Files.exists(marker));
        produce(1, Batches.of(1, "hello"));
        topics.close();
        assertTrue(Files.exists(marker));
        assertEquals(List.of("0", "2", "t 0 0", "t 1 1"),
                Files.readAllLines(data.resolve("recovery-point-offset-checkpoint")));
        open();
        assertFalse(Files.exists(marker));
    }
}
