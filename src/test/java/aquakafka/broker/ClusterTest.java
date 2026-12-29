package aquakafka.broker;

import static aquakafka.broker.Cluster.alive;
import static aquakafka.broker.Cluster.create;
import static aquakafka.broker.Cluster.metadata;
import static aquakafka.broker.Cluster.until;
import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** 브로커 세 대가 한 클러스터로 - 컨트롤러 선출, 토픽 목록 공유, 브로커가 죽고 돌아올 때 */
@Timeout(60)
class ClusterTest {

    @TempDir
    private Path data;
    private Cluster cluster;

    @BeforeEach
    void open() throws IOException {
        cluster = new Cluster(data, 3);
    }

    @AfterEach
    void close() throws IOException {
        cluster.close();
    }

    private static List<String> topics(Node node) {
        return node.topics().all().stream().map(Topic::name).toList();
    }

    private static int error(Struct created) {
        return created.structs(TOPICS).getFirst().int16(ERROR_CODE);
    }

    private int controller() throws InterruptedException {
        int[] leader = {-1};
        until(() -> {
            Set<Integer> known = new HashSet<>();
            cluster.ids().forEach(id -> known.add(cluster.node(id).controller()));
            leader[0] = known.iterator().next();
            return known.size() == 1 && cluster.ids().contains(leader[0]);
        });
        return leader[0];
    }

    /** 컨트롤러가 아닌 브로커들 */
    private List<Integer> others(int controller) {
        return cluster.ids().stream().filter(id -> id != controller).toList();
    }

    @Test
    void 어느_브로커에_만들어도_모두에게_같은_토픽() throws Exception {
        cluster.startAll(1, 2, 3);
        for (int id : cluster.ids()) {
            assertEquals(0, error(create(cluster.node(id), "from-" + id, 6, 1).join()));
        }
        List<String> all = List.of("from-1", "from-2", "from-3");
        for (int id : cluster.ids()) {
            until(() -> topics(cluster.node(id)).equals(all));
            Topic topic = cluster.node(id).topics().get("from-1").orElseThrow();
            assertEquals(cluster.node(1).topics().get("from-1").orElseThrow().id(), topic.id());
            // 파티션 여섯 개를 두 개씩
            assertEquals(2, topic.partitions().stream().filter(Topic.Partition::leading).count());
            assertEquals(2, topic.partitions().stream().filter(partition -> partition.stored().isPresent()).count());
        }
        assertEquals(ErrorCode.TOPIC_ALREADY_EXISTS.code(), error(create(cluster.node(2), "from-1", 1, 1).join()));
    }

    @Test
    void 늘린_파티션도_사본_수가_같고_모두에게_보임() throws Exception {
        cluster.startAll(1, 2, 3);
        create(cluster.node(1), "t", 1, 2).join();
        Struct grown = Cluster.send(cluster.node(others(controller()).getFirst()), Api.CREATE_PARTITIONS, 3,
                new Struct().set(VALIDATE_ONLY, false).set(TOPICS, List.of(new Struct().set(NAME, "t").set(COUNT, 4)
                        .set(ASSIGNMENTS, null)))).join();
        assertEquals(0, grown.structs(RESULTS).getFirst().int16(ERROR_CODE));
        for (int id : cluster.ids()) {
            Node node = cluster.node(id);
            until(() -> node.topics().get("t").filter(topic -> topic.partitions().size() == 4).isPresent());
            for (Topic.Partition partition : node.topics().get("t").orElseThrow().partitions()) {
                assertEquals(2, partition.replicas().size());
                assertEquals(partition.replicas().contains(id), partition.stored().isPresent());
            }
        }
    }

    @Test
    void 컨트롤러가_죽으면_남은_둘이_새로_뽑아_이어감() throws Exception {
        cluster.startAll(1, 2, 3);
        create(cluster.node(1), "before", 1, 1).join();
        int first = controller();
        cluster.crash(first);
        int second = controller();
        assertNotEquals(first, second);
        assertEquals(0, error(create(cluster.node(others(second).getFirst()), "after", 1, 1).join()));

        cluster.start(first);
        cluster.node(first).ready().join();
        assertEquals(List.of("after", "before"), topics(cluster.node(first)));
        assertEquals(second, controller());
    }

    @Test
    void 인사하고_끄면_기다리지_않고_바로_제외() throws Exception {
        cluster.startAll(1, 2, 3);
        for (int id : List.of(controller(), others(controller()).getFirst())) {
            long started = System.nanoTime();
            cluster.stop(id);
            until(() -> cluster.ids().stream().allMatch(other -> alive(cluster.node(other)).equals(cluster.ids())));
            controller();
            assertTrue(System.nanoTime() - started < Cluster.SESSION * 1_000_000L, "브로커 " + id);
            cluster.startAll(id);
        }
    }

    @Test
    void 소식이_끊긴_브로커의_파티션은_맡은_곳_없음() throws Exception {
        cluster.startAll(1, 2, 3);
        create(cluster.node(1), "t", 3, 1).join();
        int dead = others(controller()).getFirst();
        cluster.crash(dead);
        Node node = cluster.node(controller());
        until(() -> !alive(node).contains(dead));
        for (Struct partition : metadata(node).structs(TOPICS).getFirst().structs(PARTITIONS)) {
            boolean lost = partition.int32s(REPLICA_NODES).equals(List.of(dead));
            assertEquals(lost ? ErrorCode.LEADER_NOT_AVAILABLE.code() : 0, partition.int16(ERROR_CODE));
            assertEquals(lost ? List.of(dead) : List.of(), partition.int32s(OFFLINE_REPLICAS));
        }
        cluster.startAll(dead);
        assertEquals(0, metadata(node).firstError());
    }

    @Test
    void 과반수가_없으면_만들지_못하고_돌아오면_이어서() throws Exception {
        cluster.startAll(1, 2, 3);
        int controller = controller();
        List<Integer> others = others(controller);
        others.forEach(cluster::crash);
        CompletableFuture<Struct> created = create(cluster.node(controller), "t", 1, 1);
        Thread.sleep(Cluster.TIMING.fetch() * 2L);
        assertFalse(created.isDone());
        cluster.start(others.getFirst());
        // 확정되기 전에 물러났으면 다시 부탁한 것이 "이미 있음" - 앞의 기록이 뒤늦게 확정됨
        assertTrue(Set.of(0, 36).contains(error(created.join())));
        until(() -> topics(cluster.node(others.getFirst())).equals(List.of("t")));
    }

    @Test
    void 혼자만_가진_기록은_돌아왔을_때_버림() throws Exception {
        cluster.startAll(1, 2, 3);
        create(cluster.node(1), "kept", 1, 1).join();
        for (int id : cluster.ids()) {
            until(() -> topics(cluster.node(id)).equals(List.of("kept")));
        }
        int controller = controller();
        List<Integer> others = others(controller);
        others.forEach(cluster::crash);
        // 아직 컨트롤러라고 믿는 동안 자기 로그에만 저장
        CompletableFuture<Struct> lost = create(cluster.node(controller), "lost", 1, 1);
        Thread.sleep(200);
        assertFalse(lost.isDone());
        cluster.crash(controller);

        cluster.startAll(others.get(0), others.get(1));
        create(cluster.node(others.getFirst()), "next", 1, 1).join();
        cluster.startAll(controller);
        assertEquals(List.of("kept", "next"), topics(cluster.node(controller)));
        // 자른 뒤에도 과반수의 한 표 - 다른 하나가 없어도 만들 수 있음
        cluster.crash(others.getFirst());
        assertEquals(0, error(create(cluster.node(others.get(1)), "last", 1, 1).join()));
    }

    @Test
    void 모두_껐다_켜도_그대로() throws Exception {
        cluster.startAll(1, 2, 3);
        create(cluster.node(1), "t", 4, 1).join();
        until(() -> cluster.node(1).topics().contains("t"));
        Topic before = cluster.node(1).topics().get("t").orElseThrow();
        cluster.ids().forEach(cluster::stop);
        cluster.startAll(1, 2, 3);
        for (int id : cluster.ids()) {
            Topic after = cluster.node(id).topics().get("t").orElseThrow();
            assertEquals(before.id(), after.id());
            assertEquals(before.createdAt(), after.createdAt());
            assertEquals(before.partitions().stream().map(Topic.Partition::replicas).toList(),
                    after.partitions().stream().map(Topic.Partition::replicas).toList());
        }
    }

    @Test
    void 프로듀서_번호는_브로커가_달라도_겹치지_않음() throws Exception {
        cluster.startAll(1, 2, 3);
        Set<Long> ids = new HashSet<>();
        for (int i = 0; i < 300; i++) {
            for (int id : cluster.ids()) {
                Struct answer = Cluster.send(cluster.node(id), Api.INIT_PRODUCER_ID, 4, new Struct()
                        .set(TRANSACTIONAL_ID, null).set(PRODUCER_ID, -1L).set(PRODUCER_EPOCH, (short) -1)).join();
                assertEquals(0, answer.int16(ERROR_CODE));
                assertTrue(ids.add(answer.int64(PRODUCER_ID)));
            }
        }
    }

    @Test
    void 같은_번호의_브로커는_먼저_켜진_쪽만() throws Exception {
        cluster.startAll(1, 2, 3);
        int controller = controller();
        int taken = others(controller).getFirst();
        Struct answer = Cluster.send(cluster.node(controller), Api.BROKER_REGISTRATION, 4, new Struct()
                .set(BROKER_ID, taken).set(CLUSTER_ID, "cluster").set(INCARNATION_ID, UUID.randomUUID())
                .set(LISTENERS, List.of(new Struct().set(NAME, "PLAINTEXT").set(HOST, "h").set(PORT, 1))))
                .join();
        assertEquals(ErrorCode.DUPLICATE_BROKER_REGISTRATION.code(), answer.int16(ERROR_CODE));
    }
}
