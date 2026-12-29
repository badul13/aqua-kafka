package aquakafka.cluster;

import static aquakafka.cluster.Images.partition;
import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

import aquakafka.cluster.ClusterHistory.Change;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;

/** 확정된 기록에서 읽어 낸 변화 - 화면에 나오는 순서와 묶음 */
class ClusterHistoryTest {

    private final ClusterHistory history = new ClusterHistory();
    private ClusterImage image;

    private void save(long at, List<KeyValue> records) throws IOException {
        ClusterImage next = image.with(at, records);
        history.committed(at, image, next);
        image = next;
    }

    private void change(long at, Function<PartitionChanges, PartitionChanges.Update> change) throws IOException {
        save(at, change.apply(new PartitionChanges(image)).records());
    }

    private void isr(long at, int index, List<Integer> isr) throws IOException {
        save(at, List.of(MetadataRecords.Kind.PARTITION_CHANGE.record(new Struct().set(PARTITION_ID, index)
                .set(TOPIC_ID, new UUID(1, 1)).set(ISR, isr).set(LEADER, MetadataRecords.SAME_LEADER))));
    }

    private ClusterImage.Member member(int id) {
        return image.member(id).orElseThrow();
    }

    /** "시각 종류 브로커<앞의 브로커 {토픽=파티션}" */
    private void assertHistory(String... expected) {
        assertEquals(List.of(expected), history.recent().stream().map(ClusterHistoryTest::text).toList());
    }

    private static String text(Change change) {
        ClusterHistory.What what = change.what();
        return change.at() + " " + what.kind() + " " + what.broker().map(String::valueOf).orElse("없음")
                + what.from().map(from -> "<" + from).orElse("")
                + (change.partitions().isEmpty() ? "" : " " + change.partitions());
    }

    @Test
    void 말없이_꺼진_브로커의_리더를_넘기고_돌아오면_되돌림() throws IOException {
        image = Images.of(partition(0, List.of(1, 2, 3), List.of(1, 2, 3), 1),
                partition(1, List.of(1, 3, 2), List.of(1, 3, 2), 1), partition(2, List.of(2, 3), List.of(2, 3), 2));
        change(10, changes -> changes.fence(member(1)));
        save(20, List.of(Images.register(1, true)));
        change(30, changes -> changes.unfence(member(1)));
        isr(40, 0, List.of(2, 3, 1));
        isr(50, 1, List.of(3, 2, 1));
        change(9000, PartitionChanges::balance);
        assertHistory("10 LOST 1", "10 LEADER 2<1 {t=[0]}", "10 LEADER 3<1 {t=[1]}", "30 JOINED 1",
                "40 CAUGHT_UP 1 {t=[0, 1]}", "9000 RETURNED 1<2 {t=[0]}", "9000 RETURNED 1<3 {t=[1]}");
    }

    @Test
    void 끌_때는_넘기는_일부터() throws IOException {
        image = Images.of(partition(0, List.of(1, 2), List.of(1, 2), 1), partition(1, List.of(1), List.of(1), 1));
        change(10, changes -> changes.leave(member(1)));
        change(20, changes -> changes.fence(member(1)));
        assertHistory("10 LEAVING 1", "10 LEADER 2<1 {t=[0]}", "10 LEADER 없음<1 {t=[1]}", "20 LEFT 1");
    }

    @Test
    void 켜진_채로_뒤처진_사본만_따로_알림() throws IOException {
        image = Images.of(partition(0, List.of(1, 2, 3), List.of(1, 2, 3), 1));
        isr(10, 0, List.of(1, 3));
        isr(5000, 0, List.of(1, 3, 2));
        assertHistory("10 BEHIND 2 {t=[0]}", "5000 CAUGHT_UP 2 {t=[0]}");
    }

    @Test
    void 늘린_파티션은_생략() throws IOException {
        image = Images.of(partition(0, List.of(1, 2), List.of(1, 2), 1));
        save(10, List.of(partition(1, List.of(2, 1), List.of(2, 1), 2).record(new UUID(1, 1))));
        assertHistory();
        isr(20, 1, List.of(2));
        assertHistory("20 BEHIND 1 {t=[1]}");
    }

    @Test
    void 리더마다_따로_저장한_같은_변경은_한_줄로() throws IOException {
        image = Images.of(partition(0, List.of(1, 2, 3), List.of(1, 2, 3), 1),
                partition(1, List.of(2, 1, 3), List.of(2, 1, 3), 2));
        isr(10, 0, List.of(1));
        isr(20, 1, List.of(2));
        assertHistory("10 BEHIND 2 {t=[0]}", "10 BEHIND 3 {t=[0, 1]}", "20 BEHIND 1 {t=[1]}");
        // 다시 합류했다가 또 빠지면 앞의 것과 합치지 않음
        isr(30, 0, List.of(1, 3));
        isr(40, 0, List.of(1));
        assertHistory("10 BEHIND 2 {t=[0]}", "10 BEHIND 3 {t=[0, 1]}", "20 BEHIND 1 {t=[1]}",
                "30 CAUGHT_UP 3 {t=[0]}", "40 BEHIND 3 {t=[0]}");
    }

    @Test
    void 새_컨트롤러는_앞의_컨트롤러와_함께() {
        history.elected(10, 1);
        history.elected(20, 3);
        history.elected(30, 3);
        assertHistory("10 CONTROLLER 1", "20 CONTROLLER 3<1", "30 CONTROLLER 3<3");
    }

    @Test
    void 오래된_것부터_버림() {
        for (int i = 0; i < 60; i++) {
            history.elected(i, 1);
        }
        assertEquals(List.of(50, 10L), List.of(history.recent().size(), history.recent().getFirst().at()));
    }
}
