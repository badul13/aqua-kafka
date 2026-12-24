package aquakafka.broker;

import static aquakafka.broker.Cluster.create;
import static aquakafka.broker.Cluster.send;
import static aquakafka.broker.Cluster.until;
import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import aquakafka.protocol.Api;
import aquakafka.protocol.Struct;
import aquakafka.replica.Replica;
import aquakafka.storage.Batches;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** 브로커 세 대에 사본을 둔 토픽 t - 파티션은 하나 */
@Timeout(60)
abstract class ReplicatedTopic {

    static final int ALL = -1;
    static final int LONG = 30_000;
    /** 토픽 번호가 없던 버전 */
    static final UUID NO_ID = new UUID(0, 0);

    @TempDir
    Path data;
    Cluster cluster;
    int leader;

    @BeforeEach
    void open() throws IOException {
        cluster = new Cluster(data, 3);
    }

    @AfterEach
    void close() throws IOException {
        cluster.close();
    }

    void start(int replicas) throws Exception {
        cluster.startAll(1, 2, 3);
        assertEquals(0, create(cluster.node(1), "t", 1, replicas).join().firstError());
        awaitTopic();
        leader = partition(1).leader();
    }

    /** 방금 켠 브로커까지 모두 토픽을 알 때까지 */
    void awaitTopic() throws InterruptedException {
        until(() -> cluster.ids().stream().allMatch(id -> cluster.node(id).topics().contains("t")));
    }

    Topic.Partition partition(int node) {
        return cluster.node(node).topics().get("t").orElseThrow().partitions().getFirst();
    }

    Replica replica(int node) {
        return partition(node).replica();
    }

    /** 켜져 있는 브로커 중 리더가 아닌 사본 */
    List<Integer> followers() {
        return partition(leader).replicas().stream().filter(id -> id != leader && cluster.ids().contains(id)).toList();
    }

    List<Integer> isr() {
        return partition(leader).isr();
    }

    CompletableFuture<Struct> produce(int acks, int timeout, ByteBuffer batch) {
        return send(cluster.node(leader), Api.PRODUCE, 10, new Struct().set(TRANSACTIONAL_ID, null)
                .set(ACKS, (short) acks).set(TIMEOUT_MS, timeout).set(TOPIC_DATA, List.of(new Struct()
                        .set(NAME, "t").set(TOPIC_ID, NO_ID)
                        .set(PARTITION_DATA, List.of(new Struct().set(INDEX, 0).set(RECORDS, batch))))))
                .thenApply(answer -> answer.structs(RESPONSES).getFirst().structs(PARTITION_RESPONSES).getFirst());
    }

    void write(int count) {
        for (int i = 0; i < count; i++) {
            assertEquals(0, produce(ALL, LONG, Batches.of(i, "message " + i)).join().int16(ERROR_CODE));
        }
    }

    Struct consume(long offset) {
        return consume(offset, -1);
    }

    /** @param lastEpoch 마지막으로 읽은 메시지의 리더 교체 횟수 - 모르면 -1 */
    Struct consume(long offset, int lastEpoch) {
        return send(cluster.node(leader), Api.FETCH, 12, new Struct().set(REPLICA_ID, -1).set(MAX_WAIT_MS, 0)
                .set(MIN_BYTES, 1).set(MAX_BYTES, 1 << 20).set(ISOLATION_LEVEL, (byte) 0).set(SESSION_ID, 0)
                .set(SESSION_EPOCH, -1).set(TOPICS, List.of(new Struct().set(TOPIC, "t")
                        .set(TOPIC_ID, NO_ID).set(PARTITIONS, List.of(new Struct()
                                .set(PARTITION, 0).set(CURRENT_LEADER_EPOCH, -1).set(FETCH_OFFSET, offset)
                                .set(LAST_FETCHED_EPOCH, lastEpoch).set(PARTITION_MAX_BYTES, 1 << 20)))))).join()
                .structs(RESPONSES).getFirst().structs(PARTITIONS).getFirst();
    }

    Struct offset(int replicaId, long timestamp) {
        Struct found = send(cluster.node(leader), Api.LIST_OFFSETS, 9, new Struct().set(REPLICA_ID, replicaId)
                .set(ISOLATION_LEVEL, (byte) 0).set(TOPICS, List.of(new Struct().set(NAME, "t")
                        .set(PARTITIONS, List.of(new Struct().set(PARTITION_INDEX, 0)
                                .set(CURRENT_LEADER_EPOCH, -1).set(TIMESTAMP, timestamp)))))).join()
                .structs(TOPICS).getFirst().structs(PARTITIONS).getFirst();
        assertEquals(0, found.int16(ERROR_CODE));
        return found;
    }

    void assertSameFiles() throws Exception {
        awaitTopic();
        until(() -> followers().stream()
                .allMatch(id -> replica(id).log().endOffset() == replica(leader).log().endOffset()));
        Path expected = folder(leader);
        for (int follower : followers()) {
            List<Path> names = logs(expected);
            assertEquals(names, logs(folder(follower)));
            for (Path name : names) {
                assertArrayEquals(Files.readAllBytes(expected.resolve(name)),
                        Files.readAllBytes(folder(follower).resolve(name)));
            }
        }
    }

    Path folder(int node) {
        return data.resolve("node-" + node).resolve("t-0");
    }

    private static List<Path> logs(Path folder) throws IOException {
        try (var files = Files.list(folder)) {
            return files.map(Path::getFileName).filter(name -> name.toString().endsWith(".log")).sorted().toList();
        }
    }

    // ── 그룹 g ───────────────────────────────────────────

    /** 그룹을 맡은 브로커 - 정해지고 저장된 것을 다 불러올 때까지 기다림 */
    int coordinator(int asked) throws InterruptedException {
        Struct find = new Struct().set(KEY_TYPE, (byte) 0).set(COORDINATOR_KEYS, List.of("g"));
        Struct[] found = {null};
        until(() -> {
            found[0] = send(cluster.node(asked), Api.FIND_COORDINATOR, 4, find).join().structs(COORDINATORS)
                    .getFirst();
            return found[0].int16(ERROR_CODE) == 0 && cluster.ids().contains(found[0].int32(NODE_ID));
        });
        int coordinator = found[0].int32(NODE_ID);
        // 답한 브로커보다 늦게 알 수 있음
        until(() -> committed(coordinator).join().int16(ERROR_CODE) == 0);
        return coordinator;
    }

    CompletableFuture<Struct> commit(int node, long offset) {
        return send(cluster.node(node), Api.OFFSET_COMMIT, 8, new Struct().set(GROUP_ID, "g")
                .set(GENERATION_ID_OR_MEMBER_EPOCH, -1).set(MEMBER_ID, "").set(GROUP_INSTANCE_ID, null)
                .set(RETENTION_TIME_MS, -1L).set(TOPICS, List.of(new Struct().set(NAME, "t")
                        .set(TOPIC_ID, NO_ID).set(PARTITIONS, List.of(new Struct()
                                .set(PARTITION_INDEX, 0).set(COMMITTED_OFFSET, offset)
                                .set(COMMITTED_LEADER_EPOCH, -1).set(COMMITTED_METADATA, null))))));
    }

    /** @return 그룹의 결과 - 오류면 토픽 없이 */
    CompletableFuture<Struct> committed(int node) {
        return send(cluster.node(node), Api.OFFSET_FETCH, 8, new Struct().set(REQUIRE_STABLE, false)
                .set(GROUPS, List.of(new Struct().set(GROUP_ID, "g").set(TOPICS, List.of(new Struct()
                        .set(NAME, "t").set(PARTITION_INDEXES, List.of(0)))))))
                .thenApply(answer -> answer.structs(GROUPS).getFirst());
    }

    static long committedOffset(Struct group) {
        assertEquals(0, group.int16(ERROR_CODE));
        return group.structs(TOPICS).getFirst().structs(PARTITIONS).getFirst().int64(COMMITTED_OFFSET);
    }
}
