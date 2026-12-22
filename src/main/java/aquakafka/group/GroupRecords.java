package aquakafka.group;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Type.BYTES;
import static aquakafka.protocol.Type.INT32;
import static aquakafka.protocol.Type.INT64;
import static aquakafka.protocol.Type.STRING;
import static aquakafka.protocol.Type.UUID;

import aquakafka.protocol.ByteWriter;
import aquakafka.protocol.Codec;
import aquakafka.protocol.Schema;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * __consumer_offsets 에 저장하는 기록 - 모양은 Kafka 와 같음 (GroupCoordinatorRecordHelpers)
 * 키의 앞 2바이트는 기록의 종류, 값의 앞 2바이트는 버전, 그 뒤는 메시지 정의 그대로
 */
final class GroupRecords {

    static final int OLD_OFFSET = 0;
    static final int OFFSET = 1;
    static final int GROUP = 2;

    private static final Schema OFFSET_KEY = Schema.of("OffsetCommitKey", "none",
            field("Group", STRING, "0+"),
            field("Topic", STRING, "0+"),
            field("Partition", INT32, "0+"));

    private static final Schema OFFSET_VALUE = Schema.of("OffsetCommitValue", "4+",
            field("Offset", INT64, "0+"),
            field("LeaderEpoch", INT32, "3+").fallback(-1),
            field("Metadata", STRING, "0+"),
            field("CommitTimestamp", INT64, "0+"),
            field("ExpireTimestamp", INT64, "1").fallback(-1L),
            field("TopicId", UUID, "4+").tagged(0));

    private static final Schema GROUP_KEY = Schema.of("GroupMetadataKey", "none",
            field("Group", STRING, "0+"));

    private static final Schema GROUP_VALUE = Schema.of("GroupMetadataValue", "4+",
            field("ProtocolType", STRING, "0+"),
            field("Generation", INT32, "0+"),
            field("Protocol", STRING, "0+").nullable("0+"),
            field("Leader", STRING, "0+").nullable("0+"),
            field("CurrentStateTimestamp", INT64, "2+").fallback(-1L),
            array("Members", "0+",
                    field("MemberId", STRING, "0+"),
                    field("GroupInstanceId", STRING, "3+").nullable("3+").fallback(null),
                    field("ClientId", STRING, "0+"),
                    field("ClientHost", STRING, "0+"),
                    field("RebalanceTimeout", INT32, "1+").fallback(-1),
                    field("SessionTimeout", INT32, "0+"),
                    field("Subscription", BYTES, "0+"),
                    field("Assignment", BYTES, "0+")));

    /** 쓰는 버전 - 4 는 필드가 늘지 않아 Kafka 도 아직 3 */
    private static final int GROUP_VERSION = 3;
    private static final int OFFSET_VERSION = 4;
    /** 만료 시각이 있는 마지막 버전 */
    private static final int EXPIRING_OFFSET_VERSION = 1;

    private GroupRecords() {
    }

    /** @param assignments 멤버 번호 → 맡은 파티션 */
    static KeyValue group(Group group, Map<String, ByteBuffer> assignments) {
        List<Struct> members = new ArrayList<>();
        for (Member member : group.members()) {
            members.add(new Struct()
                    .set("MemberId", member.id)
                    .set("GroupInstanceId", member.instanceId)
                    .set("ClientId", member.clientId)
                    .set("ClientHost", member.clientHost)
                    .set("RebalanceTimeout", member.rebalanceTimeout())
                    .set("SessionTimeout", member.sessionTimeout())
                    .set("Subscription", member.metadata(group.protocol()))
                    .set("Assignment", assignments.getOrDefault(member.id, Member.NOTHING)));
        }
        return new KeyValue(groupKey(group.id), write(GROUP_VERSION, GROUP_VALUE, new Struct()
                .set("ProtocolType", group.protocolType() == null ? "" : group.protocolType())
                .set("Generation", group.generation())
                .set("Protocol", group.protocol())
                .set("Leader", group.leader())
                .set("CurrentStateTimestamp", group.stateSince())
                .set("Members", members)));
    }

    static KeyValue groupRemoved(String group) {
        return new KeyValue(groupKey(group), null);
    }

    static KeyValue offset(String group, String topic, int partition, CommittedOffset offset) {
        int version = offset.expiresAt() == -1 ? OFFSET_VERSION : EXPIRING_OFFSET_VERSION;
        return new KeyValue(offsetKey(group, topic, partition), write(version, OFFSET_VALUE, new Struct()
                .set("Offset", offset.offset())
                .set("LeaderEpoch", offset.leaderEpoch())
                .set("Metadata", offset.metadata())
                .set("CommitTimestamp", offset.committedAt())
                .set("ExpireTimestamp", offset.expiresAt())
                .set("TopicId", offset.topicId())));
    }

    static KeyValue offsetRemoved(String group, String topic, int partition) {
        return new KeyValue(offsetKey(group, topic, partition), null);
    }

    private static ByteBuffer groupKey(String group) {
        return write(GROUP, 0, GROUP_KEY, new Struct().set("Group", group));
    }

    private static ByteBuffer offsetKey(String group, String topic, int partition) {
        return write(OFFSET, 0, OFFSET_KEY,
                new Struct().set("Group", group).set("Topic", topic).set("Partition", partition));
    }

    private static ByteBuffer write(int version, Schema schema, Struct message) {
        return write(version, version, schema, message);
    }

    /** @param prefix 앞 2바이트 */
    private static ByteBuffer write(int prefix, int version, Schema schema, Struct message) {
        ByteWriter out = new ByteWriter();
        out.int16(prefix);
        Codec.write(schema, version, message, out);
        return ByteBuffer.wrap(out.toByteArray());
    }

    /** 기록의 종류 */
    static int kind(ByteBuffer key) {
        return key.getShort(0);
    }

    static Struct readOffsetKey(ByteBuffer key) {
        return read(0, OFFSET_KEY, key);
    }

    static Struct readGroupKey(ByteBuffer key) {
        return read(0, GROUP_KEY, key);
    }

    static CommittedOffset readOffset(ByteBuffer value) {
        Struct offset = read(value.getShort(0), OFFSET_VALUE, value);
        return new CommittedOffset(offset.int64("Offset"), offset.int32("LeaderEpoch"), offset.string("Metadata"),
                offset.int64("CommitTimestamp"), offset.int64("ExpireTimestamp"), offset.uuid("TopicId"));
    }

    /** 멤버가 쓸 수 있던 방식 중 고른 것만 저장돼 있음 */
    static void restore(Group group, ByteBuffer value) {
        Struct saved = read(value.getShort(0), GROUP_VALUE, value);
        String protocol = saved.string("Protocol");
        List<Member> members = new ArrayList<>();
        for (Struct one : saved.structs("Members")) {
            int session = one.int32("SessionTimeout");
            int rebalance = one.int32("RebalanceTimeout");
            Member member = new Member(one.string("MemberId"), one.string("GroupInstanceId"), one.string("ClientId"),
                    one.string("ClientHost"), List.of(new Member.Protocol(protocol, one.bytes("Subscription"))),
                    rebalance == -1 ? session : rebalance, session);
            member.assignment = one.bytes("Assignment");
            members.add(member);
        }
        String type = saved.string("ProtocolType");
        group.restore(type.isEmpty() ? null : type, protocol, saved.int32("Generation"), saved.string("Leader"),
                saved.int64("CurrentStateTimestamp"), members);
    }

    private static Struct read(int version, Schema schema, ByteBuffer bytes) {
        return Codec.read(schema, version, bytes.duplicate().position(Short.BYTES), Spans.NONE);
    }
}
