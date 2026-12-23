package aquakafka.broker;

import static aquakafka.broker.Cluster.create;
import static aquakafka.broker.Cluster.replication;
import static aquakafka.broker.Cluster.send;
import static aquakafka.broker.Cluster.until;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.replica.Replica;
import aquakafka.storage.Batches;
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
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** 브로커 세 대에 사본 셋 - 메시지가 퍼지고 확정되는 순서, 사본이 뒤처지고 따라잡을 때 */
@Timeout(60)
class ReplicationTest {

    private static final int ALL = -1;
    private static final int LONG = 30_000;
    /** 토픽 번호가 없던 버전 */
    private static final UUID NO_ID = new UUID(0, 0);

    @TempDir
    private Path data;
    private Cluster cluster;
    private int leader;

    @BeforeEach
    void open() throws IOException {
        cluster = new Cluster(data, 3);
    }

    @AfterEach
    void close() {
        cluster.close();
    }

    /** 파티션 하나짜리 토픽 t 의 사본을 세 브로커에 */
    private void start() throws Exception {
        cluster.startAll(1, 2, 3);
        assertEquals(0, create(cluster.node(1), "t", 1, 3).join().firstError());
        until(() -> cluster.ids().stream().allMatch(id -> cluster.node(id).topics().contains("t")));
        leader = partition(1).leader();
    }

    private Topic.Partition partition(int node) {
        return cluster.node(node).topics().get("t").partitions().getFirst();
    }

    private Replica replica(int node) {
        return partition(node).replica();
    }

    private List<Integer> followers() {
        return cluster.ids().stream().filter(id -> id != leader).toList();
    }

    private CompletableFuture<Struct> produce(int acks, int timeout, ByteBuffer batch) {
        return send(cluster.node(leader), Api.PRODUCE, 9, new Struct().set("TransactionalId", null)
                .set("Acks", (short) acks).set("TimeoutMs", timeout).set("TopicData", List.of(new Struct()
                        .set("Name", "t").set("TopicId", NO_ID)
                        .set("PartitionData", List.of(new Struct().set("Index", 0).set("Records", batch))))))
                .thenApply(answer -> answer.structs("Responses").getFirst().structs("PartitionResponses").getFirst());
    }

    private void write(int count) {
        for (int i = 0; i < count; i++) {
            assertEquals(0, produce(ALL, LONG, Batches.of(i, "message " + i)).join().int16("ErrorCode"));
        }
    }

    private Struct consume(long offset) {
        return send(cluster.node(leader), Api.FETCH, 12, new Struct().set("ReplicaId", -1).set("MaxWaitMs", 0)
                .set("MinBytes", 1).set("MaxBytes", 1 << 20).set("IsolationLevel", (byte) 0).set("SessionId", 0)
                .set("SessionEpoch", -1).set("Topics", List.of(new Struct().set("Topic", "t")
                        .set("TopicId", NO_ID).set("Partitions", List.of(new Struct()
                                .set("Partition", 0).set("CurrentLeaderEpoch", -1).set("FetchOffset", offset)
                                .set("PartitionMaxBytes", 1 << 20)))))).join()
                .structs("Responses").getFirst().structs("Partitions").getFirst();
    }

    /** @return 없으면 -1 */
    private long offset(int replicaId, long timestamp) {
        Struct found = send(cluster.node(leader), Api.LIST_OFFSETS, 9, new Struct().set("ReplicaId", replicaId)
                .set("IsolationLevel", (byte) 0).set("Topics", List.of(new Struct().set("Name", "t")
                        .set("Partitions", List.of(new Struct().set("PartitionIndex", 0)
                                .set("CurrentLeaderEpoch", -1).set("Timestamp", timestamp)))))).join()
                .structs("Topics").getFirst().structs("Partitions").getFirst();
        assertEquals(0, found.int16("ErrorCode"));
        return found.has("Offset") ? found.int64("Offset") : -1;
    }

    private List<Integer> isr() {
        return partition(leader).isr();
    }

    private void assertSameFiles() throws Exception {
        until(() -> cluster.ids().stream()
                .allMatch(id -> replica(id).log().endOffset() == replica(leader).log().endOffset()));
        Path expected = data.resolve("node-" + leader).resolve("t-0");
        for (int follower : followers()) {
            Path folder = data.resolve("node-" + follower).resolve("t-0");
            List<Path> names = logs(expected);
            assertEquals(names, logs(folder));
            for (Path name : names) {
                assertArrayEquals(Files.readAllBytes(expected.resolve(name)), Files.readAllBytes(folder.resolve(name)));
            }
        }
    }

    private static List<Path> logs(Path folder) throws IOException {
        try (var files = Files.list(folder)) {
            return files.map(Path::getFileName).filter(name -> name.toString().endsWith(".log")).sorted().toList();
        }
    }

    @Test
    void 모든_사본이_같은_바이트() throws Exception {
        cluster.log = new LogConfig(1000, Long.MAX_VALUE, -1, -1, 1000, 200);
        start();
        write(50);
        assertSameFiles();
        // 확정된 자리는 다음번에 가져갈 때 전해짐
        until(() -> cluster.ids().stream().allMatch(id -> replica(id).log().highWatermark() == 50));
    }

    @Test
    void 모두_받을_때까지_응답도_소비도_기다림() throws Exception {
        start();
        write(1);
        followers().forEach(cluster::crash);
        assertEquals(0, produce(1, LONG, Batches.of(5, "leader only")).join().int16("ErrorCode"));
        CompletableFuture<Struct> waiting = produce(ALL, LONG, Batches.of(6, "all"));
        Struct late = produce(ALL, 50, Batches.of(7, "late")).join();
        assertEquals(ErrorCode.REQUEST_TIMED_OUT.code(), late.int16("ErrorCode"));
        assertEquals(3, late.int64("BaseOffset"));
        assertFalse(waiting.isDone());

        assertEquals(4, replica(leader).log().endOffset());
        Struct seen = consume(1);
        assertEquals(List.of(0, 1L, 0), List.of(seen.int16("ErrorCode"), seen.int64("HighWatermark"),
                seen.records("Records").remaining()));
        // 끝은 소비자에게 1, 사본을 채우는 브로커에게 4
        assertEquals(1, offset(-1, -1));
        assertEquals(4, offset(leader % 3 + 1, -1));
        assertEquals(-1, offset(-1, 5));

        cluster.start(leader % 3 + 1, (leader + 1) % 3 + 1);
        assertEquals(0, waiting.join().int16("ErrorCode"));
        until(() -> consume(1).records("Records").hasRemaining());
        assertEquals(1, offset(-1, 5));
        assertSameFiles();
    }

    @Test
    void 뒤처진_사본을_빼고_이어가다가_따라잡으면_다시() throws Exception {
        cluster.replication = replication(1, 600);
        start();
        write(3);
        int down = followers().getFirst();
        cluster.crash(down);
        // 빠질 때까지만 멈춤
        write(3);
        until(() -> !isr().contains(down));
        assertEquals(6, consume(0).int64("HighWatermark"));

        cluster.start(down);
        until(() -> isr().size() == 3);
        assertSameFiles();
        write(1);
    }

    /** 새로 쓴 것이 있어야 뒤처진 것으로 봄 - 끝까지 가진 사본은 꺼져 있어도 그대로 */
    private void loseOneFollower() throws Exception {
        cluster.crash(followers().getFirst());
        assertEquals(0, produce(1, LONG, Batches.of(1, "leader only")).join().int16("ErrorCode"));
        until(() -> isr().size() == 2);
    }

    @Test
    void 최소_사본_수를_채우면_하나가_꺼져도_받음() throws Exception {
        cluster.replication = replication(2, 600);
        start();
        write(1);
        loseOneFollower();
        write(1);
        assertEquals(3, consume(0).int64("HighWatermark"));
    }

    @Test
    void 최소_사본_수보다_모자라면_받지_않고_확정도_멈춤() throws Exception {
        cluster.replication = replication(3, 600);
        start();
        write(1);
        loseOneFollower();
        assertEquals(ErrorCode.NOT_ENOUGH_REPLICAS.code(),
                produce(ALL, LONG, Batches.of(1, "refused")).join().int16("ErrorCode"));
        assertEquals(2, replica(leader).log().endOffset());
        Thread.sleep(300);
        assertEquals(1, consume(0).int64("HighWatermark"));
    }

    @Test
    void 오래_꺼져_있던_사본은_남은_첫_메시지부터() throws Exception {
        cluster.replication = replication(1, 600);
        cluster.log = new LogConfig(1000, Long.MAX_VALUE, 3000, -1, 1000, 200);
        start();
        write(5);
        int down = followers().getFirst();
        cluster.crash(down);
        write(60);
        until(() -> !isr().contains(down));
        // 기다리면 30초 뒤에 시작
        replica(leader).log().deleteOld(System.currentTimeMillis());
        long start = replica(leader).log().startOffset();
        assertTrue(start > 5);

        cluster.start(down);
        until(() -> isr().size() == 3);
        assertEquals(start, replica(down).log().startOffset());
        assertEquals(65, replica(down).log().endOffset());
    }

    @Test
    void 끝을_잃은_리더에_맞춰_팔로워도_버림() throws Exception {
        start();
        write(5);
        until(() -> followers().stream().allMatch(id -> replica(id).log().endOffset() == 5));
        cluster.crash(leader);
        // 리더의 디스크에서 마지막 메시지들이 사라진 것처럼
        Path log = data.resolve("node-" + leader).resolve("t-0").resolve("00000000000000000000.log");
        byte[] bytes = Files.readAllBytes(log);
        Files.write(log, Arrays.copyOf(bytes, bytes.length / 5 * 3));
        Files.deleteIfExists(data.resolve("node-" + leader).resolve(".kafka_cleanshutdown"));
        Files.deleteIfExists(data.resolve("node-" + leader).resolve("recovery-point-offset-checkpoint"));
        cluster.startAll(leader);
        until(() -> cluster.ids().stream().allMatch(id -> replica(id).log().endOffset() == 3));
        write(1);
        assertSameFiles();
    }

    @Test
    void 그룹도_모든_사본에_저장된_뒤에_응답() throws Exception {
        start();
        Struct find = new Struct().set("KeyType", (byte) 0).set("CoordinatorKeys", List.of("g"));
        until(() -> send(cluster.node(1), Api.FIND_COORDINATOR, 4, find).join().firstError() == 0);
        int coordinator = send(cluster.node(1), Api.FIND_COORDINATOR, 4, find).join().structs("Coordinators")
                .getFirst().int32("NodeId");
        until(() -> cluster.node(coordinator).topics().contains("__consumer_offsets"));
        assertEquals(0, commit(coordinator, 7).join().firstError());
        assertEquals(7, committed(coordinator).join());

        cluster.ids().stream().filter(id -> id != coordinator).toList().forEach(cluster::crash);
        CompletableFuture<Struct> waiting = commit(coordinator, 8);
        CompletableFuture<Long> reading = committed(coordinator);
        Thread.sleep(200);
        assertFalse(waiting.isDone());
        assertFalse(reading.isDone());
        cluster.start(coordinator % 3 + 1, (coordinator + 1) % 3 + 1);
        assertEquals(0, waiting.join().firstError());
        assertEquals(8, reading.join());
    }

    private CompletableFuture<Struct> commit(int node, long offset) {
        return send(cluster.node(node), Api.OFFSET_COMMIT, 8, new Struct().set("GroupId", "g")
                .set("GenerationIdOrMemberEpoch", -1).set("MemberId", "").set("GroupInstanceId", null)
                .set("RetentionTimeMs", -1L).set("Topics", List.of(new Struct().set("Name", "t")
                        .set("TopicId", NO_ID).set("Partitions", List.of(new Struct()
                                .set("PartitionIndex", 0).set("CommittedOffset", offset)
                                .set("CommittedLeaderEpoch", -1).set("CommittedMetadata", null))))));
    }

    private CompletableFuture<Long> committed(int node) {
        return send(cluster.node(node), Api.OFFSET_FETCH, 8, new Struct().set("RequireStable", false)
                .set("Groups", List.of(new Struct().set("GroupId", "g").set("Topics", List.of(new Struct()
                        .set("Name", "t").set("PartitionIndexes", List.of(0)))))))
                .thenApply(answer -> answer.structs("Groups").getFirst().structs("Topics").getFirst()
                        .structs("Partitions").getFirst().int64("CommittedOffset"));
    }
}
