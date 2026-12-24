package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

import aquakafka.cluster.ClusterImage.Partition;
import aquakafka.cluster.MetadataRecords.Kind;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;

/** 브로커가 켜지고 꺼질 때 누가 리더가 되는지 */
class PartitionChangesTest {

    private static final UUID TOPIC = new UUID(1, 1);

    private ClusterImage image = ClusterImage.EMPTY;

    /** 켜진 브로커 1, 2, 3 */
    private void open(Partition... partitions) throws IOException {
        List<KeyValue> records = new ArrayList<>();
        for (int id = 1; id <= 3; id++) {
            records.add(Kind.REGISTER_BROKER.record(new Struct().set(BROKER_ID, id)
                    .set(INCARNATION_ID, new UUID(0, id)).set(BROKER_EPOCH, (long) id).set(FENCED, false)
                    .set(IN_CONTROLLED_SHUTDOWN, false).set(END_POINTS, List.of(new Struct().set(NAME, "PLAINTEXT")
                            .set(HOST, "h").set(PORT, id).set(SECURITY_PROTOCOL, (short) 0)))));
        }
        records.addAll(new ClusterImage.TopicInfo("t", TOPIC, 0, List.of(partitions)).records());
        image = image.with(0, records);
    }

    private static Partition partition(int index, List<Integer> replicas, List<Integer> isr, int leader) {
        return new Partition(index, replicas, isr, leader, 0, 0);
    }

    /** @return 새 리더를 찾은 파티션 수 */
    private int change(Function<PartitionChanges, PartitionChanges.Update> change) throws IOException {
        PartitionChanges.Update update = change.apply(new PartitionChanges(image));
        image = image.with(0, update.records());
        return update.elected();
    }

    private ClusterImage.Member member(int id) {
        return image.member(id).orElseThrow();
    }

    private void assertPartition(int index, List<Integer> isr, int leader, int leaderEpoch, int epoch) {
        Partition found = image.topic("t").orElseThrow().partitions().get(index);
        assertEquals(new Partition(index, found.replicas(), isr, leader, leaderEpoch, epoch), found);
    }

    @Test
    void 꺼진_브로커의_파티션은_배치한_순서대로_다음_사본에게() throws IOException {
        open(partition(0, List.of(1, 2, 3), List.of(3, 2, 1), 1), partition(1, List.of(2, 1, 3), List.of(2, 1, 3), 2),
                partition(2, List.of(2, 3), List.of(2, 3), 2), partition(3, List.of(1, 2, 3), List.of(1, 3), 1));
        assertEquals(2, change(changes -> changes.fence(member(1))));
        assertPartition(0, List.of(3, 2), 2, 1, 1);
        // 리더가 그대로면 교체 횟수도 그대로
        assertPartition(1, List.of(2, 3), 2, 0, 1);
        assertPartition(2, List.of(2, 3), 2, 0, 0);
        // 따라잡지 못한 2 는 건너뜀
        assertPartition(3, List.of(3), 3, 1, 1);
        assertEquals(true, member(1).fenced());
    }

    @Test
    void 마지막_사본까지_꺼지면_돌아올_때까지_비워_둠() throws IOException {
        open(partition(0, List.of(1, 2), List.of(1, 2), 1));
        change(changes -> changes.fence(member(1)));
        assertEquals(0, change(changes -> changes.fence(member(2))));
        assertPartition(0, List.of(2), -1, 2, 2);
        // 1 은 메시지가 모자랄 수 있음
        assertEquals(0, change(changes -> changes.unfence(member(1))));
        assertPartition(0, List.of(2), -1, 2, 2);
        assertEquals(1, change(changes -> changes.unfence(member(2))));
        assertPartition(0, List.of(2), 2, 3, 3);
    }

    @Test
    void 끄는_중인_브로커는_맡기지_않음() throws IOException {
        open(partition(0, List.of(1, 2), List.of(1, 2), 1));
        change(changes -> changes.leave(member(2)));
        assertPartition(0, List.of(1), 1, 0, 1);
        assertEquals(true, member(2).leaving());
        assertEquals(0, change(changes -> changes.leave(member(1))));
        assertPartition(0, List.of(1), -1, 1, 2);
        assertEquals(false, image.leads(1));
    }

    @Test
    void 되돌리기는_첫_사본이_따라잡은_파티션만() throws IOException {
        open(partition(0, List.of(1, 2, 3), List.of(2, 3, 1), 2), partition(1, List.of(1, 2, 3), List.of(2, 3), 3),
                partition(2, List.of(3, 1), List.of(3, 1), 3));
        assertEquals(1, change(PartitionChanges::balance));
        assertPartition(0, List.of(2, 3, 1), 1, 1, 1);
        assertPartition(1, List.of(2, 3), 3, 0, 0);
        assertPartition(2, List.of(3, 1), 3, 0, 0);
    }
}
