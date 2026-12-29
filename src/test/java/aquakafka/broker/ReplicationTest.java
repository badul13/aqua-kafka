package aquakafka.broker;

import static aquakafka.broker.Cluster.replication;
import static aquakafka.broker.Cluster.until;
import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.Batches;
import aquakafka.storage.FlushConfig;
import aquakafka.storage.LogConfig;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** 브로커 세 대에 사본 셋 - 메시지가 퍼지고 확정되는 순서, 사본이 뒤처지고 따라잡을 때 */
class ReplicationTest extends ReplicatedTopic {

    @Test
    void 모든_사본이_같은_바이트() throws Exception {
        cluster.log = new LogConfig(1000, Long.MAX_VALUE, -1, -1, 1000, 200, FlushConfig.DEFAULT);
        start(3);
        write(50);
        assertSameFiles();
        // 확정된 자리는 다음번에 가져갈 때 전해짐
        until(() -> cluster.ids().stream().allMatch(id -> replica(id).log().highWatermark() == 50));
    }

    @Test
    void 모두_받을_때까지_응답도_소비도_기다림() throws Exception {
        start(3);
        write(1);
        followers().forEach(cluster::crash);
        assertEquals(0, produce(1, LONG, Batches.of(5, "leader only")).join().int16(ERROR_CODE));
        CompletableFuture<Struct> waiting = produce(ALL, LONG, Batches.of(6, "all"));
        Struct late = produce(ALL, 50, Batches.of(7, "late")).join();
        assertEquals(ErrorCode.REQUEST_TIMED_OUT.code(), late.int16(ERROR_CODE));
        assertEquals(3, late.int64(BASE_OFFSET));
        assertFalse(waiting.isDone());

        assertEquals(4, replica(leader).log().endOffset());
        Struct seen = consume(1);
        assertEquals(List.of(0, 1L, 0), List.of(seen.int16(ERROR_CODE), seen.int64(HIGH_WATERMARK),
                seen.bytes(RECORDS).remaining()));
        // 끝은 소비자에게 1, 사본을 채우는 브로커에게 4
        assertEquals(1, offset(-1, -1).int64(OFFSET));
        assertEquals(4, offset(leader % 3 + 1, -1).int64(OFFSET));
        assertFalse(offset(-1, 5).has(OFFSET));

        cluster.start(leader % 3 + 1, (leader + 1) % 3 + 1);
        assertEquals(0, waiting.join().int16(ERROR_CODE));
        until(() -> consume(1).bytes(RECORDS).hasRemaining());
        assertEquals(1, offset(-1, 5).int64(OFFSET));
        assertSameFiles();
    }

    @Test
    void 뒤처진_사본을_빼고_이어가다가_따라잡으면_다시() throws Exception {
        cluster.replication = replication(1, 600);
        start(3);
        write(3);
        int down = followers().getFirst();
        cluster.crash(down);
        // 빠질 때까지만 멈춤
        write(3);
        until(() -> !isr().contains(down));
        assertEquals(6, consume(0).int64(HIGH_WATERMARK));

        cluster.start(down);
        until(() -> isr().size() == 3);
        assertSameFiles();
        write(1);
    }

    /** 새로 쓴 것이 있어야 뒤처진 것으로 봄 - 끝까지 가진 사본은 꺼져 있어도 그대로 */
    private void loseOneFollower() throws Exception {
        cluster.crash(followers().getFirst());
        assertEquals(0, produce(1, LONG, Batches.of(1, "leader only")).join().int16(ERROR_CODE));
        until(() -> isr().size() == 2);
    }

    @Test
    void 최소_사본_수를_채우면_하나가_꺼져도_받음() throws Exception {
        cluster.replication = replication(2, 600);
        start(3);
        write(1);
        loseOneFollower();
        write(1);
        assertEquals(3, consume(0).int64(HIGH_WATERMARK));
    }

    @Test
    void 최소_사본_수보다_모자라면_받지_않고_확정도_멈춤() throws Exception {
        cluster.replication = replication(3, 600);
        start(3);
        write(1);
        loseOneFollower();
        assertEquals(ErrorCode.NOT_ENOUGH_REPLICAS.code(),
                produce(ALL, LONG, Batches.of(1, "refused")).join().int16(ERROR_CODE));
        assertEquals(2, replica(leader).log().endOffset());
        Thread.sleep(300);
        assertEquals(1, consume(0).int64(HIGH_WATERMARK));
    }

    @Test
    void 오래_꺼져_있던_사본은_남은_첫_메시지부터() throws Exception {
        cluster.replication = replication(1, 600);
        cluster.log = new LogConfig(1000, Long.MAX_VALUE, 3000, -1, 1000, 200, FlushConfig.DEFAULT);
        start(3);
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

    private void deleteTopic() {
        assertEquals(0, Cluster.send(cluster.node(leader), Api.DELETE_TOPICS, 5,
                new Struct().set(TOPIC_NAMES, List.of("t"))).join().firstError());
    }

    @Test
    void 지워지면_사본을_기다리던_쓰기도_끝남() throws Exception {
        start(3);
        write(1);
        int down = followers().getFirst();
        cluster.crash(down);
        CompletableFuture<Struct> waiting = produce(ALL, LONG, Batches.of(1, "never"));
        Thread.sleep(200);
        assertFalse(waiting.isDone());
        deleteTopic();
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code(), waiting.join().int16(ERROR_CODE));
    }

    @Test
    void 꺼진_사이에_지우고_다시_만들어도_옛_메시지와_안_섞임() throws Exception {
        start(3);
        write(5);
        int down = followers().getFirst();
        cluster.crash(down);
        deleteTopic();
        until(() -> cluster.ids().stream().noneMatch(id -> cluster.node(id).topics().contains("t")));
        cluster.ids().forEach(id -> assertFalse(Files.exists(folder(id))));

        int first = cluster.ids().getFirst();
        assertEquals(0, Cluster.create(cluster.node(first), "t", 1, 3).join().firstError());
        awaitTopic();
        // 꺼진 줄 아직 모르면 꺼진 브로커가 리더로 뽑혔다가 옮겨 감
        until(() -> cluster.ids().contains(partition(first).leader()));
        leader = partition(first).leader();
        until(() -> partition(leader).leading());
        assertEquals(0, produce(1, LONG, Batches.of(1, "new")).join().int16(ERROR_CODE));
        cluster.start(down);
        until(() -> isr().size() == 3);
        assertSameFiles();
        assertEquals(1, replica(down).log().endOffset());
    }

    @Test
    void 그룹도_모든_사본에_저장된_뒤에_응답() throws Exception {
        start(3);
        int coordinator = coordinator(1);
        assertEquals(0, commit(coordinator, 7).join().firstError());
        assertEquals(7, committedOffset(committed(coordinator).join()));

        cluster.ids().stream().filter(id -> id != coordinator).toList().forEach(cluster::crash);
        CompletableFuture<Struct> waiting = commit(coordinator, 8);
        CompletableFuture<Struct> reading = committed(coordinator);
        Thread.sleep(200);
        assertFalse(waiting.isDone());
        assertFalse(reading.isDone());
        cluster.start(coordinator % 3 + 1, (coordinator + 1) % 3 + 1);
        assertEquals(0, waiting.join().firstError());
        assertEquals(8, committedOffset(reading.join()));
    }
}
