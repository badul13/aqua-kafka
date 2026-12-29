package aquakafka.broker;

import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.Batches;
import aquakafka.storage.FlushConfig;
import aquakafka.storage.LogConfig;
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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static aquakafka.protocol.FieldNames.*;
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
    private Node node;
    private Topics topics;
    private Broker broker;

    @BeforeEach
    void open() throws IOException {
        node = Nodes.start(data, 2, true, config, GroupConfig.DEFAULT);
        topics = node.topics();
        broker = node.broker();
        if (!topics.contains("t")) {
            node.createTopic("t", 2);
        }
    }

    @AfterEach
    void close() {
        node.close();
    }

    private CompletableFuture<Struct> send(Api api, int version, Struct body) {
        return broker.handle(new RequestHeader(api, version, 1, "c"), body, "/127.0.0.1", positions -> { });
    }

    private Struct produce(int partition, ByteBuffer records) {
        return send(Api.PRODUCE, 12, new Struct().set(ACKS, (short) 1).set(TIMEOUT_MS, 1000)
                .set(TOPIC_DATA, List.of(new Struct().set(NAME, "t").set(TOPIC_ID, Uuids.ZERO)
                        .set(PARTITION_DATA, List.of(new Struct().set(INDEX, partition).set(RECORDS, records))))))
                .join().structs(RESPONSES).getFirst().structs(PARTITION_RESPONSES).getFirst();
    }

    private CompletableFuture<Struct> fetch(int maxWait, int minBytes, long... offsets) {
        List<Struct> partitions = IntStream.range(0, offsets.length)
                .mapToObj(i -> new Struct().set(PARTITION, i).set(CURRENT_LEADER_EPOCH, -1)
                        .set(FETCH_OFFSET, offsets[i]).set(LAST_FETCHED_EPOCH, -1)
                        .set(PARTITION_MAX_BYTES, 1 << 20)).toList();
        return send(Api.FETCH, 12, new Struct().set(MAX_WAIT_MS, maxWait).set(MIN_BYTES, minBytes)
                .set(MAX_BYTES, 1 << 20).set(ISOLATION_LEVEL, (byte) 0).set(SESSION_ID, 0).set(SESSION_EPOCH, -1)
                .set(TOPICS, List.of(new Struct().set(TOPIC, "t").set(TOPIC_ID, Uuids.ZERO)
                        .set(PARTITIONS, partitions))));
    }

    private void deleteTopic() {
        assertEquals(0, send(Api.DELETE_TOPICS, 5, new Struct().set(TOPIC_NAMES, List.of("t"))).join().firstError());
    }

    /** 데이터 폴더에서 이 모양인 것 */
    private List<Path> folders(String pattern) throws IOException {
        try (Stream<Path> files = Files.list(data)) {
            return files.filter(file -> file.getFileName().toString().matches(pattern)).sorted().toList();
        }
    }

    private static List<Integer> sizes(Struct response) {
        return response.structs(RESPONSES).getFirst().structs(PARTITIONS).stream()
                .map(partition -> partition.bytes(RECORDS).remaining()).toList();
    }

    @Test
    void 기다리던_읽기는_새_메시지가_오면_끝남() {
        CompletableFuture<Struct> waiting = fetch(FOREVER, 1, 0, 0);
        assertFalse(waiting.isDone());
        ByteBuffer batch = Batches.of(1, "hello");
        assertEquals(0L, produce(1, batch).int64(BASE_OFFSET));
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
        Struct partition = fetch(FOREVER, 1, 5).join().structs(RESPONSES).getFirst()
                .structs(PARTITIONS).getFirst();
        assertEquals(ErrorCode.OFFSET_OUT_OF_RANGE.code(), (short) partition.int16(ERROR_CODE));
    }

    @Test
    void 재시작_후에도_같은_메시지() throws IOException {
        ByteBuffer batch = Batches.of(1, "hello", "world");
        produce(0, batch);
        node.close();
        open();
        ByteBuffer read = fetch(0, 1, 0).join().structs(RESPONSES).getFirst().structs(PARTITIONS).getFirst()
                .bytes(RECORDS);
        assertEquals(batch.slice(21, batch.capacity() - 21), read.slice(21, read.remaining() - 21));
        assertEquals(2L, produce(0, batch).int64(BASE_OFFSET));
    }

    @Test
    void 지우고_다시_만든_토픽은_처음부터() throws IOException {
        ByteBuffer batch = Batches.of(1, "hello", "world");
        produce(0, batch);
        produce(1, batch);
        deleteTopic();
        assertEquals(List.of(), folders("t-\\d"));
        assertEquals(2, folders("t-\\d\\.[0-9a-f]{32}-delete").size());
        assertEquals(List.of("0", "0"), Files.readAllLines(data.resolve("recovery-point-offset-checkpoint")));
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(), (short) produce(0, batch).int16(ERROR_CODE));

        node.createTopic("t", 2);
        assertEquals(List.of(0), sizes(fetch(0, 1, 0).join()));
        assertEquals(0L, produce(0, batch).int64(BASE_OFFSET));
        assertEquals("version: 0\ntopic_id: " + Uuids.text(topics.get("t").orElseThrow().id()),
                Files.readString(data.resolve("t-0").resolve("partition.metadata")));
        node.close();
        open();
        assertEquals(List.of(batch.capacity()), sizes(fetch(0, 1, 0).join()));
    }

    @Test
    void 지워지면_기다리던_읽기도_끝남() {
        CompletableFuture<Struct> waiting = fetch(FOREVER, 1, 0, 0);
        assertFalse(waiting.isDone());
        deleteTopic();
        waiting.join().structs(RESPONSES).getFirst().structs(PARTITIONS).forEach(partition ->
                assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(), (short) partition.int16(ERROR_CODE)));
    }

    @Test
    void 쓰고_읽는_도중에_지워도_고장이_아님() throws Exception {
        ByteBuffer batch = Batches.of(1, "hello");
        Set<Integer> expected = Set.of(0, (int) ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(),
                (int) ErrorCode.NOT_LEADER_OR_FOLLOWER.code());
        AtomicBoolean stopped = new AtomicBoolean();
        Set<Integer> seen = ConcurrentHashMap.newKeySet();
        try (ExecutorService clients = Executors.newFixedThreadPool(2)) {
            clients.execute(() -> {
                while (!stopped.get()) {
                    seen.add(produce(0, batch.duplicate()).int16(ERROR_CODE));
                }
            });
            clients.execute(() -> {
                while (!stopped.get()) {
                    seen.add(fetch(0, 1, 0).join().structs(RESPONSES).getFirst().structs(PARTITIONS).getFirst()
                            .int16(ERROR_CODE));
                }
            });
            for (int round = 0; round < 30; round++) {
                Thread.sleep(5);
                deleteTopic();
                node.createTopic("t", 2);
            }
            stopped.set(true);
        }
        assertTrue(expected.containsAll(seen), seen.toString());
    }

    @Test
    void 꺼져_있던_사이에_지워진_토픽의_폴더는_옆으로() throws IOException {
        ByteBuffer batch = Batches.of(1, "hello");
        produce(0, batch);
        produce(1, batch);
        node.close();
        Files.writeString(data.resolve("t-0").resolve("partition.metadata"),
                "version: 0\ntopic_id: " + Uuids.text(Uuids.random()));
        // 번호를 적지 않던 때의 폴더 - 지금 토픽의 것으로
        Files.delete(data.resolve("t-1").resolve("partition.metadata"));
        open();
        assertEquals(1, folders("t-0\\.[0-9a-f]{32}-stray").size());
        assertEquals(1, folders("__cluster_metadata-0").size());
        assertEquals(List.of(0, batch.capacity()), sizes(fetch(0, 1, 0, 0).join()));
        assertEquals(0L, produce(0, batch).int64(BASE_OFFSET));
        assertTrue(Files.exists(data.resolve("t-1").resolve("partition.metadata")));
        node.close();
        open();
        assertEquals(1, folders(".*-stray").size());
    }

    @Test
    void 대소문자만_다른_토픽은_폴더가_겹칠_때만_거절() {
        boolean shared = data.resolve("a").equals(data.resolve("A"));
        if (shared) {
            assertThrows(IllegalArgumentException.class, () -> node.createTopic("T", 1));
        } else {
            node.createTopic("T", 1);
        }
        assertEquals(shared ? List.of("t") : List.of("T", "t"), topics.all().stream().map(Topic::name).toList());
    }

    @Test
    void 발급한_프로듀서_번호는_매번_다름() {
        Struct request = new Struct().set(TRANSACTIONAL_ID, null).set(PRODUCER_ID, -1L)
                .set(PRODUCER_EPOCH, (short) -1);
        long[] ids = new long[3];
        Arrays.setAll(ids, i -> send(Api.INIT_PRODUCER_ID, 4, request).join().int64(PRODUCER_ID));
        assertEquals(3, Arrays.stream(ids).distinct().count());
    }

    @Test
    void 읽던_파일이_차면_최소_크기를_더_기다리지_않음() throws IOException {
        ByteBuffer batch = Batches.of(1, "hello");
        node.close();
        config = new LogConfig(batch.capacity() * 2, 1000, -1, -1, 300_000, 4096, FlushConfig.DEFAULT);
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
        node.close();
        assertTrue(Files.exists(marker));
        assertEquals(List.of("0", "2", "t 0 0", "t 1 1"),
                Files.readAllLines(data.resolve("recovery-point-offset-checkpoint")));
        open();
        assertFalse(Files.exists(marker));
    }
}
