package aquakafka.cluster;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Field.uint16;
import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ByteWriter;
import aquakafka.protocol.Codec;
import aquakafka.protocol.Schema;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Varints;
import aquakafka.storage.KeyValue;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * __cluster_metadata 에 저장하는 기록 - 모양은 Kafka 4.3.0 의 common/metadata 정의 그대로
 * 값의 앞은 틀의 버전 · 기록의 종류 · 기록의 버전, 키는 없음 (MetadataRecordSerde)
 */
final class MetadataRecords {

    enum Kind {
        REGISTER_BROKER(0, 1, Schema.of("RegisterBrokerRecord", "0+",
                field(BROKER_ID, "0+"),
                field(INCARNATION_ID, "0+"),
                field(BROKER_EPOCH, "0+"),
                array(END_POINTS, "0+",
                        field(NAME, "0+"),
                        field(HOST, "0+"),
                        uint16(PORT, "0+"),
                        field(SECURITY_PROTOCOL, "0+")),
                array(FEATURES, "0+",
                        field(NAME, "0+"),
                        field(MIN_SUPPORTED_VERSION, "0+"),
                        field(MAX_SUPPORTED_VERSION, "0+")),
                field(RACK, "0+").nullable("0+").fallback(null),
                field(FENCED, "0+").fallback(true),
                field(IN_CONTROLLED_SHUTDOWN, "1+"))),

        TOPIC(2, 0, Schema.of("TopicRecord", "0+",
                field(NAME, "0+"),
                field(TOPIC_ID, "0+"))),

        PARTITION(3, 0, Schema.of("PartitionRecord", "0+",
                field(PARTITION_ID, "0+").fallback(-1),
                field(TOPIC_ID, "0+"),
                field(REPLICAS, "0+"),
                field(ISR, "0+"),
                field(REMOVING_REPLICAS, "0+"),
                field(ADDING_REPLICAS, "0+"),
                field(LEADER, "0+").fallback(-1),
                field(LEADER_RECOVERY_STATE, "0+").tagged(0),
                field(LEADER_EPOCH, "0+").fallback(-1),
                field(PARTITION_EPOCH, "0+").fallback(-1))),

        /** 바뀐 것만 - Leader 가 -2 면 리더는 그대로 */
        PARTITION_CHANGE(5, 0, Schema.of("PartitionChangeRecord", "0+",
                field(PARTITION_ID, "0+").fallback(-1),
                field(TOPIC_ID, "0+"),
                field(ISR, "0+").nullable("0+").fallback(null).tagged(0),
                field(LEADER, "0+").fallback(-2).tagged(1),
                field(REPLICAS, "0+").nullable("0+").fallback(null).tagged(2),
                field(REMOVING_REPLICAS, "0+").nullable("0+").fallback(null).tagged(3),
                field(ADDING_REPLICAS, "0+").nullable("0+").fallback(null).tagged(4),
                field(LEADER_RECOVERY_STATE, "0+").fallback((byte) -1).tagged(5))),

        REMOVE_TOPIC(9, 0, Schema.of("RemoveTopicRecord", "0+",
                field(TOPIC_ID, "0+"))),

        PRODUCER_IDS(15, 0, Schema.of("ProducerIdsRecord", "0+",
                field(BROKER_ID, "0+"),
                field(BROKER_EPOCH, "0+").fallback(-1L),
                field(NEXT_PRODUCER_ID, "0+"))),

        /** 1 이면 켜짐, -1 이면 꺼짐, 0 이면 그대로 */
        BROKER_REGISTRATION_CHANGE(17, 1, Schema.of("BrokerRegistrationChangeRecord", "0+",
                field(BROKER_ID, "0+"),
                field(BROKER_EPOCH, "0+"),
                field(FENCED_CHANGE, "0+").tagged(0),
                field(IN_CONTROLLED_SHUTDOWN_CHANGE, "1+").tagged(1)));

        private final int key;
        private final int version;
        private final Schema schema;

        Kind(int key, int version, Schema schema) {
            this.key = key;
            this.version = version;
            this.schema = schema;
        }

        KeyValue record(Struct value) {
            ByteWriter out = new ByteWriter();
            out.int8(FRAME_VERSION);
            // 128 보다 작은 varint 는 1바이트 그대로
            out.int8(key);
            out.int8(version);
            Codec.write(schema, version, value, out);
            return new KeyValue(null, ByteBuffer.wrap(out.toByteArray()));
        }
    }

    static final int SAME_LEADER = -2;
    static final byte ON = 1;
    static final byte OFF = -1;

    private static final int FRAME_VERSION = 1;

    record Decoded(Kind kind, Struct value) {
    }

    private MetadataRecords() {
    }

    static Decoded decode(KeyValue record) throws IOException {
        ByteBuffer in = record.value().duplicate();
        int frame = Varints.readUnsigned(in);
        int key = Varints.readUnsigned(in);
        int version = Varints.readUnsigned(in);
        for (Kind kind : Kind.values()) {
            if (frame == FRAME_VERSION && kind.key == key && version <= kind.version) {
                return new Decoded(kind, Codec.read(kind.schema, version, in, Spans.NONE));
            }
        }
        throw new IOException("모르는 메타데이터 기록 - 종류 " + key + " 버전 " + version);
    }
}
