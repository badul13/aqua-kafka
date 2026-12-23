package aquakafka.cluster;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.arrayOf;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Type.BOOL;
import static aquakafka.protocol.Type.INT16;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.INT64;
import static aquakafka.protocol.Type.INT8;
import static aquakafka.protocol.Type.STRING;
import static aquakafka.protocol.Type.UINT16;
import static aquakafka.protocol.Type.UUID;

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
                field("BrokerId", INT32, "0+"),
                field("IncarnationId", UUID, "0+"),
                field("BrokerEpoch", INT64, "0+"),
                array("EndPoints", "0+",
                        field("Name", STRING, "0+"),
                        field("Host", STRING, "0+"),
                        field("Port", UINT16, "0+"),
                        field("SecurityProtocol", INT16, "0+")),
                array("Features", "0+",
                        field("Name", STRING, "0+"),
                        field("MinSupportedVersion", INT16, "0+"),
                        field("MaxSupportedVersion", INT16, "0+")),
                field("Rack", STRING, "0+").nullable("0+").fallback(null),
                field("Fenced", BOOL, "0+").fallback(true),
                field("InControlledShutdown", BOOL, "1+"))),

        TOPIC(2, 0, Schema.of("TopicRecord", "0+",
                field("Name", STRING, "0+"),
                field("TopicId", UUID, "0+"))),

        PARTITION(3, 0, Schema.of("PartitionRecord", "0+",
                field("PartitionId", INT32, "0+").fallback(-1),
                field("TopicId", UUID, "0+"),
                arrayOf("Replicas", INT32, "0+"),
                arrayOf("Isr", INT32, "0+"),
                arrayOf("RemovingReplicas", INT32, "0+"),
                arrayOf("AddingReplicas", INT32, "0+"),
                field("Leader", INT32, "0+").fallback(-1),
                field("LeaderRecoveryState", INT8, "0+").tagged(0),
                field("LeaderEpoch", INT32, "0+").fallback(-1),
                field("PartitionEpoch", INT32, "0+").fallback(-1))),

        /** 바뀐 것만 - Leader 가 -2 면 리더는 그대로 */
        PARTITION_CHANGE(5, 0, Schema.of("PartitionChangeRecord", "0+",
                field("PartitionId", INT32, "0+").fallback(-1),
                field("TopicId", UUID, "0+"),
                arrayOf("Isr", INT32, "0+").nullable("0+").fallback(null).tagged(0),
                field("Leader", INT32, "0+").fallback(-2).tagged(1),
                arrayOf("Replicas", INT32, "0+").nullable("0+").fallback(null).tagged(2),
                arrayOf("RemovingReplicas", INT32, "0+").nullable("0+").fallback(null).tagged(3),
                arrayOf("AddingReplicas", INT32, "0+").nullable("0+").fallback(null).tagged(4),
                field("LeaderRecoveryState", INT8, "0+").fallback((byte) -1).tagged(5))),

        PRODUCER_IDS(15, 0, Schema.of("ProducerIdsRecord", "0+",
                field("BrokerId", INT32, "0+"),
                field("BrokerEpoch", INT64, "0+").fallback(-1L),
                field("NextProducerId", INT64, "0+"))),

        /** 1 이면 켜짐, -1 이면 꺼짐, 0 이면 그대로 */
        BROKER_REGISTRATION_CHANGE(17, 1, Schema.of("BrokerRegistrationChangeRecord", "0+",
                field("BrokerId", INT32, "0+"),
                field("BrokerEpoch", INT64, "0+"),
                field("Fenced", INT8, "0+").tagged(0),
                field("InControlledShutdown", INT8, "1+").tagged(1)));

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
