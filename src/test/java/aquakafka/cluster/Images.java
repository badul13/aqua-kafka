package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterImage.Partition;
import aquakafka.cluster.MetadataRecords.Kind;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** 시험용 클러스터 모습 */
final class Images {

    private Images() {
    }

    /** 켜진 브로커 1, 2, 3 과 토픽 t */
    static ClusterImage of(Partition... partitions) throws IOException {
        List<KeyValue> records = new ArrayList<>();
        for (int id = 1; id <= 3; id++) {
            records.add(register(id, false));
        }
        records.addAll(new ClusterImage.TopicInfo("t", new UUID(1, 1), 0, List.of(partitions)).records());
        return ClusterImage.EMPTY.with(0, records);
    }

    static KeyValue register(int id, boolean fenced) {
        return Kind.REGISTER_BROKER.record(new Struct().set(BROKER_ID, id)
                .set(INCARNATION_ID, new UUID(0, id)).set(BROKER_EPOCH, (long) id).set(FENCED, fenced)
                .set(IN_CONTROLLED_SHUTDOWN, false).set(END_POINTS, List.of(new Struct().set(NAME, "PLAINTEXT")
                        .set(HOST, "h").set(PORT, id).set(SECURITY_PROTOCOL, (short) 0))));
    }

    static Partition partition(int index, List<Integer> replicas, List<Integer> isr, int leader) {
        return new Partition(index, replicas, isr, leader, 0, 0);
    }
}
