package aquakafka.broker;

import static aquakafka.broker.Cluster.metadata;
import static aquakafka.broker.Cluster.send;
import static aquakafka.broker.Cluster.until;
import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import aquakafka.cluster.ClusterHistory;
import aquakafka.cluster.ClusterHistory.Kind;
import aquakafka.cluster.ClusterInfo;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.Batches;
import aquakafka.storage.RecordBatch;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

/** 리더가 죽거나 물러났을 때 - 확정된 메시지는 하나도 잃지 않고, 확정되지 않은 것은 모두가 버림 */
class LeaderChangeTest extends ReplicatedTopic {

    /** 켜진 브로커 모두가 old 가 아닌 새 리더를 알 때까지 */
    private void awaitNewLeader(int old) throws InterruptedException {
        awaitLeader(cluster.ids().stream().filter(id -> id != old).toList(), old);
    }

    private void awaitLeader(List<Integer> asked, int old) throws InterruptedException {
        awaitTopic();
        until(() -> asked.stream().map(id -> partition(id).leader()).distinct().count() == 1
                && partition(asked.getFirst()).leader() != old && partition(asked.getFirst()).leader() > 0);
        leader = partition(asked.getFirst()).leader();
    }

    private void awaitFullIsr(int size) throws InterruptedException {
        awaitTopic();
        until(() -> cluster.ids().stream().allMatch(id -> partition(id).isr().size() == size));
    }

    /** 다시 켰을 때 뒤쪽 메시지가 없도록 - 디스크에 다 쓰기 전에 전원이 나간 것처럼 */
    private void loseTail(int node, int kept, int total) throws IOException {
        Path log = folder(node).resolve("00000000000000000000.log");
        byte[] bytes = Files.readAllBytes(log);
        Files.write(log, Arrays.copyOf(bytes, bytes.length / total * kept));
        Path folder = data.resolve("node-" + node);
        Files.deleteIfExists(folder.resolve(".kafka_cleanshutdown"));
        Files.deleteIfExists(folder.resolve("recovery-point-offset-checkpoint"));
    }

    private Struct endOf(int epoch) {
        return send(cluster.node(leader), Api.OFFSET_FOR_LEADER_EPOCH, 4, new Struct().set(REPLICA_ID, -1)
                .set(TOPICS, List.of(new Struct().set(TOPIC, "t").set(PARTITIONS, List.of(new Struct()
                        .set(PARTITION, 0).set(CURRENT_LEADER_EPOCH, -1).set(LEADER_EPOCH, epoch)))))).join()
                .structs(TOPICS).getFirst().structs(PARTITIONS).getFirst();
    }

    private void assertEnd(int asked, int epoch, long offset) {
        Struct end = endOf(asked);
        assertEquals(List.of(0, epoch, offset),
                List.of(end.int16(ERROR_CODE), end.int32(LEADER_EPOCH), end.int64(END_OFFSET)));
    }

    @Test
    void 리더가_죽으면_사본이_이어받고_돌아온_브로커는_따라감() throws Exception {
        start(3);
        write(5);
        int first = leader;
        cluster.crash(first);
        awaitNewLeader(first);
        assertEquals(1, partition(leader).leaderEpoch());
        assertFalse(isr().contains(first));
        write(3);
        assertEquals(8, consume(0).int64(HIGH_WATERMARK));
        assertEquals(List.of(0, 1), List.of(offset(-1, -2).int32(LEADER_EPOCH), offset(-1, -1).int32(LEADER_EPOCH)));

        assertEnd(0, 0, 5);
        assertEnd(1, 1, 8);
        assertEnd(2, -1, -1);

        cluster.start(first);
        awaitFullIsr(3);
        assertNotEquals(first, partition(first).leader());
        assertSameFiles();
        write(1);
    }

    @Test
    void 리더가_옮겨_간_과정은_어느_브로커에서_봐도_같음() throws Exception {
        start(3);
        int first = leader;
        cluster.crash(first);
        awaitNewLeader(first);
        cluster.start(first);
        awaitFullIsr(3);
        List<ClusterHistory.Change> known = history(leader);
        // 꺼져 있던 브로커도 나머지의 기록에서 그때의 시각까지
        until(() -> cluster.ids().stream().allMatch(id -> history(id).equals(known)));
        assertEquals(List.of(Kind.LOST, Kind.LEADER, Kind.JOINED, Kind.CAUGHT_UP),
                known.stream().map(one -> one.what().kind()).filter(kind -> kind != Kind.CONTROLLER).skip(3)
                        .toList());
        ClusterHistory.Change moved = known.stream().filter(one -> one.what().kind() == Kind.LEADER).findFirst()
                .orElseThrow();
        assertEquals(new ClusterHistory.What(Kind.LEADER, Optional.of(leader), Optional.of(first)), moved.what());
        assertEquals("{t=[0]}", moved.partitions().toString());
        assertTrue(cluster.node(first).broker().cluster().brokers().stream()
                .allMatch(one -> one.state() == ClusterInfo.State.ON));
    }

    private List<ClusterHistory.Change> history(int node) {
        return cluster.node(node).broker().cluster().changes();
    }

    @Test
    void 끄기_전에_리더부터_넘기고_새_리더를_알려_줌() throws Exception {
        start(3);
        write(3);
        int old = leader;
        Node leaving = cluster.node(old);
        long started = System.nanoTime();
        leaving.leave();
        assertTrue(System.nanoTime() - started < Cluster.SESSION * 1_000_000L);
        // 끄기 전에 나머지 모두가 이미 앎
        List<Integer> rest = cluster.ids().stream().filter(id -> id != old).toList();
        rest.forEach(id -> assertNotEquals(old, partition(id).leader()));

        Struct refused = produce(1, LONG, Batches.of(1, "late")).join();
        leader = partition(rest.getFirst()).leader();
        assertEquals(ErrorCode.NOT_LEADER_OR_FOLLOWER.code(), refused.int16(ERROR_CODE));
        assertEquals(leader, refused.struct(CURRENT_LEADER).orElseThrow().int32(LEADER_ID));
        UUID topic = leaving.topics().get("t").orElseThrow().id();
        Struct fetched = send(leaving, Api.FETCH, 16, new Struct().set(REPLICA_STATE, null).set(MAX_WAIT_MS, LONG)
                .set(MIN_BYTES, 1).set(MAX_BYTES, 1 << 20).set(ISOLATION_LEVEL, (byte) 0).set(SESSION_ID, 0)
                .set(SESSION_EPOCH, -1).set(TOPICS, List.of(new Struct().set(TOPIC_ID, topic)
                        .set(PARTITIONS, List.of(new Struct().set(PARTITION, 0).set(CURRENT_LEADER_EPOCH, 0)
                                .set(FETCH_OFFSET, 0L).set(LAST_FETCHED_EPOCH, -1)
                                .set(PARTITION_MAX_BYTES, 1 << 20)))))).join();
        assertEquals(leader, fetched.structs(NODE_ENDPOINTS).getFirst().int32(NODE_ID));

        cluster.crash(old);
        write(1);
        assertEquals(4, consume(0).int64(HIGH_WATERMARK));
    }

    @Test
    void 혼자_떨어진_옛_리더가_받은_것은_돌아와서_버림() throws Exception {
        start(3);
        write(3);
        until(() -> cluster.ids().stream().allMatch(id -> replica(id).log().highWatermark() == 3));
        int old = leader;
        cluster.isolate(old);
        // 아직 리더라고 믿는 동안 받은 것 - 확정은 안 됨
        CompletableFuture<Struct> unsafe = produce(1, LONG, Batches.of(1, "lost"));
        assertEquals(3, unsafe.join().int64(BASE_OFFSET));
        CompletableFuture<Struct> waiting = produce(ALL, LONG, Batches.of(1, "lost too"));

        awaitLeader(cluster.ids().stream().filter(id -> id != old).toList(), old);
        write(4);
        int next = leader;
        leader = old;
        assertEquals(List.of(3L, 0), List.of(consume(3).int64(HIGH_WATERMARK),
                consume(3).bytes(RECORDS).remaining()));
        assertFalse(waiting.isDone());

        cluster.reconnect(old);
        assertEquals(ErrorCode.NOT_LEADER_OR_FOLLOWER.code(), waiting.join().int16(ERROR_CODE));
        leader = next;
        awaitFullIsr(3);
        assertEquals(7, replica(old).log().endOffset());
        assertSameFiles();
        // 옛 리더에서 버려진 것까지 읽은 소비자에게도 갈라진 자리를 알림
        Struct diverged = consume(5, 0);
        assertEquals(List.of(0, 3L), List.of(diverged.struct(DIVERGING_EPOCH).orElseThrow().int32(EPOCH),
                diverged.struct(DIVERGING_EPOCH).orElseThrow().int64(END_OFFSET)));
        assertEquals(ErrorCode.OFFSET_OUT_OF_RANGE.code(), consume(5, 9).int16(ERROR_CODE));
    }

    @Test
    void 끝을_잃고_돌아온_유일한_리더에_나머지가_맞춤() throws Exception {
        start(2);
        write(5);
        int only = leader;
        int follower = followers().getFirst();
        until(() -> replica(follower).log().endOffset() == 5);
        cluster.crash(follower);
        until(() -> isr().equals(List.of(only)));
        cluster.crash(only);
        loseTail(only, 3, 5);
        cluster.startAll(only);
        awaitNewLeader(-1);
        assertEquals(only, leader);
        assertEquals(3, replica(only).log().endOffset());

        cluster.start(follower);
        awaitFullIsr(2);
        assertEquals(3, replica(follower).log().endOffset());
        write(1);
        assertSameFiles();
    }

    @Test
    void 뒤처진_사본은_혼자_남아도_리더가_될_수_없음() throws Exception {
        start(2);
        write(1);
        int only = leader;
        int behind = followers().getFirst();
        int other = 6 - only - behind;
        cluster.crash(behind);
        until(() -> isr().equals(List.of(only)));
        write(2);
        cluster.crash(only);
        cluster.startAll(behind);
        until(() -> partition(other).leader() == -1);
        Struct topic = metadata(cluster.node(other)).structs(TOPICS).getFirst();
        assertEquals(ErrorCode.LEADER_NOT_AVAILABLE.code(),
                topic.structs(PARTITIONS).getFirst().int16(ERROR_CODE));
        assertEquals(List.of(only), partition(other).isr());

        cluster.start(only);
        awaitNewLeader(-1);
        assertEquals(only, leader);
        awaitFullIsr(2);
        assertEquals(3, consume(0).int64(HIGH_WATERMARK));
        assertSameFiles();
    }

    @Test
    void 돌아온_브로커에게_리더를_되돌려_줌() throws Exception {
        cluster.balanceInterval = 300;
        start(3);
        write(2);
        int preferred = leader;
        cluster.crash(preferred);
        awaitNewLeader(preferred);
        write(2);
        cluster.start(preferred);
        awaitTopic();
        until(() -> cluster.ids().stream().allMatch(id -> partition(id).leader() == preferred));
        leader = preferred;
        write(2);
        awaitFullIsr(3);
        assertEquals(6, consume(0).int64(HIGH_WATERMARK));
        assertSameFiles();
    }

    @Test
    void 다시_보낸_메시지는_새_리더도_한_번만_저장() throws Exception {
        start(3);
        assertEquals(0, sent(0).int64(BASE_OFFSET));
        assertEquals(1, sent(1).int64(BASE_OFFSET));
        int old = leader;
        cluster.crash(old);
        awaitNewLeader(old);
        assertEquals(1, sent(1).int64(BASE_OFFSET));
        assertEquals(2, sent(2).int64(BASE_OFFSET));
        assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER.code(), sent(7).int16(ERROR_CODE));
        assertEquals(3, replica(leader).log().endOffset());
    }

    private Struct sent(int sequence) {
        return produce(ALL, LONG, Batches.from(7, sequence, "message " + sequence)).join();
    }

    /** 저장됐다고 답할 때까지 같은 순번으로 다시 보냄 - 클라이언트의 재시도처럼 */
    private long sendUntilStored(int sequence) throws InterruptedException {
        while (true) {
            for (int id : cluster.ids()) {
                Struct result;
                try {
                    leader = partition(id).leader();
                    result = produce(ALL, 300, Batches.from(7, sequence, "message " + sequence)).join();
                } catch (RuntimeException e) {
                    // 방금 꺼졌거나 아직 준비 중인 브로커
                    continue;
                }
                if (result.int16(ERROR_CODE) == 0) {
                    return result.int64(BASE_OFFSET);
                }
            }
            Thread.sleep(20);
        }
    }

    @Test
    void 브로커가_번갈아_죽고_끊겨도_저장됐다고_답한_메시지는_한_번씩_모두_있음() throws Exception {
        cluster.balanceInterval = 500;
        start(3);
        AtomicBoolean stopped = new AtomicBoolean();
        CompletableFuture<List<Long>> writing = CompletableFuture.supplyAsync(() -> {
            List<Long> stored = new ArrayList<>();
            try {
                while (!stopped.get()) {
                    stored.add(sendUntilStored(stored.size()));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return stored;
        });
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int round = 0; round < 6; round++) {
            int victim = 1 + random.nextInt(3);
            switch (random.nextInt(3)) {
                case 0 -> {
                    cluster.crash(victim);
                    Thread.sleep(random.nextInt(2 * Cluster.SESSION));
                    cluster.start(victim);
                }
                case 1 -> {
                    cluster.stop(victim);
                    cluster.start(victim);
                }
                default -> {
                    cluster.isolate(victim);
                    Thread.sleep(random.nextInt(2 * Cluster.SESSION));
                    cluster.reconnect(victim);
                }
            }
            // 메시지를 모두 가진 브로커가 둘은 되게
            awaitFullIsr(3);
        }
        stopped.set(true);
        List<Long> stored = writing.join();
        assertEquals(LongStream.range(0, stored.size()).boxed().toList(), stored, "씨앗 " + seed);
        assertEquals(IntStream.range(0, stored.size()).mapToObj(i -> "message " + i).toList(),
                readAll(stored.size()), "씨앗 " + seed);
        assertSameFiles();
    }

    /** 읽는 사이에 리더가 바뀌어도 이어서 count 개까지 */
    private List<String> readAll(int count) throws InterruptedException {
        List<String> values = new ArrayList<>();
        while (values.size() < count) {
            awaitNewLeader(-1);
            ByteBuffer in = consume(values.size()).bytes(RECORDS);
            for (RecordBatch batch : RecordBatch.all(in)) {
                try {
                    batch.records().forEach(one -> values.add(StandardCharsets.UTF_8.decode(one.value()).toString()));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        return values;
    }

    // ── 그룹 ─────────────────────────────────────────────

    private CompletableFuture<Struct> join(int node, String memberId) {
        return send(cluster.node(node), Api.JOIN_GROUP, 9, new Struct().set(GROUP_ID, "g")
                .set(SESSION_TIMEOUT_MS, LONG).set(REBALANCE_TIMEOUT_MS, LONG).set(MEMBER_ID, memberId)
                .set(GROUP_INSTANCE_ID, null).set(PROTOCOL_TYPE, "consumer").set(REASON, null)
                .set(PROTOCOLS, List.of(new Struct().set(NAME, "range")
                        .set(PROTOCOL_METADATA, ByteBuffer.allocate(0)))));
    }

    /** 번호를 받아 다시 참가 */
    private CompletableFuture<Struct> enter(int node) {
        return join(node, join(node, "").join().string(MEMBER_ID));
    }

    private int heartbeat(int node, String memberId, int generation) {
        return send(cluster.node(node), Api.HEARTBEAT, 4, new Struct().set(GROUP_ID, "g")
                .set(GENERATION_ID, generation).set(MEMBER_ID, memberId).set(GROUP_INSTANCE_ID, null)).join()
                .int16(ERROR_CODE);
    }

    private int sync(int node, String memberId, int generation) {
        return send(cluster.node(node), Api.SYNC_GROUP, 5, new Struct().set(GROUP_ID, "g")
                .set(GENERATION_ID, generation).set(MEMBER_ID, memberId).set(GROUP_INSTANCE_ID, null)
                .set(PROTOCOL_TYPE, "consumer").set(PROTOCOL_NAME, "range")
                .set(ASSIGNMENTS, List.of(new Struct().set(MEMBER_ID, memberId)
                        .set(ASSIGNMENT, ByteBuffer.allocate(4))))).join().int16(ERROR_CODE);
    }

    @Test
    void 담당_브로커가_죽어도_멤버와_커밋은_그대로() throws Exception {
        start(3);
        int old = coordinator(1);
        assertEquals(0, commit(old, 7).join().firstError());
        String member = enter(old).join().string(MEMBER_ID);
        assertEquals(0, sync(old, member, 1));
        cluster.crash(old);
        int next = coordinator(cluster.ids().getFirst());
        assertNotEquals(old, next);
        assertEquals(0, heartbeat(next, member, 1));
        assertEquals(ErrorCode.ILLEGAL_GENERATION.code(), heartbeat(next, member, 2));
        assertEquals(7, committedOffset(committed(next).join()));

        // 돌아와도 담당은 그대로
        cluster.start(old);
        cluster.node(old).ready().join();
        assertEquals(next, coordinator(old));
    }

    @Test
    void 담당을_넘기면_기다리던_요청은_새_담당을_찾으라고_답함() throws Exception {
        start(3);
        int old = coordinator(1);
        assertEquals(0, commit(old, 7).join().firstError());
        String member = enter(old).join().string(MEMBER_ID);
        assertEquals(0, sync(old, member, 1));
        // 앞의 멤버가 다시 참가할 때까지 기다리는 중
        CompletableFuture<Struct> joining = enter(old);
        assertFalse(joining.isDone());

        cluster.node(old).leave();
        assertEquals(ErrorCode.NOT_COORDINATOR.code(), joining.join().int16(ERROR_CODE));
        assertEquals(ErrorCode.NOT_COORDINATOR.code(), heartbeat(old, member, 1));
        cluster.crash(old);
        int next = coordinator(cluster.ids().getFirst());
        assertEquals(7, committedOffset(committed(next).join()));
        // 다시 나누던 것은 저장되지 않음 - 멤버는 앞 세대 그대로
        assertEquals(0, heartbeat(next, member, 1));
    }
}
