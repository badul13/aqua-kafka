package aquakafka.group;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.FieldNames.*;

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

    static final int OLD_OFFSET_KIND = 0;
    static final int OFFSET_KIND = 1;
    static final int GROUP_KIND = 2;

    private static final Schema OFFSET_KEY = Schema.of("OffsetCommitKey", "none",
            field(GROUP, "0+"),
            field(TOPIC, "0+"),
            field(PARTITION, "0+"));

    private static final Schema OFFSET_VALUE = Schema.of("OffsetCommitValue", "4+",
            field(OFFSET, "0+"),
            field(LEADER_EPOCH, "3+").fallback(-1),
            field(OFFSET_METADATA, "0+"),
            field(COMMIT_TIMESTAMP, "0+"),
            field(EXPIRE_TIMESTAMP, "1").fallback(-1L),
            field(TOPIC_ID, "4+").tagged(0));

    private static final Schema GROUP_KEY = Schema.of("GroupMetadataKey", "none",
            field(GROUP, "0+"));

    private static final Schema GROUP_VALUE = Schema.of("GroupMetadataValue", "4+",
            field(PROTOCOL_TYPE, "0+"),
            field(GENERATION, "0+"),
            field(PROTOCOL, "0+").nullable("0+"),
            field(LEADER_MEMBER, "0+").nullable("0+"),
            field(CURRENT_STATE_TIMESTAMP, "2+").fallback(-1L),
            array(MEMBERS, "0+",
                    field(MEMBER_ID, "0+"),
                    field(GROUP_INSTANCE_ID, "3+").nullable("3+").fallback(null),
                    field(CLIENT_ID, "0+"),
                    field(CLIENT_HOST, "0+"),
                    field(REBALANCE_TIMEOUT, "1+").fallback(-1),
                    field(SESSION_TIMEOUT, "0+"),
                    field(SUBSCRIPTION, "0+"),
                    field(ASSIGNMENT, "0+")));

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
                    .set(MEMBER_ID, member.id)
                    .set(GROUP_INSTANCE_ID, member.instanceId)
                    .set(CLIENT_ID, member.clientId)
                    .set(CLIENT_HOST, member.clientHost)
                    .set(REBALANCE_TIMEOUT, member.rebalanceTimeout())
                    .set(SESSION_TIMEOUT, member.sessionTimeout())
                    .set(SUBSCRIPTION, member.metadata(group.protocol()))
                    .set(ASSIGNMENT, assignments.getOrDefault(member.id, Member.NOTHING)));
        }
        return new KeyValue(groupKey(group.id), write(GROUP_VERSION, GROUP_VALUE, new Struct()
                .set(PROTOCOL_TYPE, group.protocolType() == null ? "" : group.protocolType())
                .set(GENERATION, group.generation())
                .set(PROTOCOL, group.protocol())
                .set(LEADER_MEMBER, group.leader())
                .set(CURRENT_STATE_TIMESTAMP, group.stateSince())
                .set(MEMBERS, members)));
    }

    static KeyValue groupRemoved(String group) {
        return new KeyValue(groupKey(group), null);
    }

    static KeyValue offset(String group, String topic, int partition, CommittedOffset offset) {
        int version = offset.expiresAt() == -1 ? OFFSET_VERSION : EXPIRING_OFFSET_VERSION;
        return new KeyValue(offsetKey(group, topic, partition), write(version, OFFSET_VALUE, new Struct()
                .set(OFFSET, offset.offset())
                .set(LEADER_EPOCH, offset.leaderEpoch())
                .set(OFFSET_METADATA, offset.metadata())
                .set(COMMIT_TIMESTAMP, offset.committedAt())
                .set(EXPIRE_TIMESTAMP, offset.expiresAt())
                .set(TOPIC_ID, offset.topicId())));
    }

    static KeyValue offsetRemoved(String group, String topic, int partition) {
        return new KeyValue(offsetKey(group, topic, partition), null);
    }

    private static ByteBuffer groupKey(String group) {
        return write(GROUP_KIND, 0, GROUP_KEY, new Struct().set(GROUP, group));
    }

    private static ByteBuffer offsetKey(String group, String topic, int partition) {
        return write(OFFSET_KIND, 0, OFFSET_KEY,
                new Struct().set(GROUP, group).set(TOPIC, topic).set(PARTITION, partition));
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
        return new CommittedOffset(offset.int64(OFFSET), offset.int32(LEADER_EPOCH), offset.string(OFFSET_METADATA),
                offset.int64(COMMIT_TIMESTAMP), offset.int64(EXPIRE_TIMESTAMP), offset.uuid(TOPIC_ID));
    }

    /** 멤버가 쓸 수 있던 방식 중 고른 것만 저장돼 있음 */
    static void restore(Group group, ByteBuffer value) {
        Struct saved = read(value.getShort(0), GROUP_VALUE, value);
        String protocol = saved.string(PROTOCOL);
        List<Member> members = new ArrayList<>();
        for (Struct one : saved.structs(MEMBERS)) {
            int session = one.int32(SESSION_TIMEOUT);
            int rebalance = one.int32(REBALANCE_TIMEOUT);
            Member member = new Member(one.string(MEMBER_ID), one.string(GROUP_INSTANCE_ID), one.string(CLIENT_ID),
                    one.string(CLIENT_HOST), List.of(new Member.Protocol(protocol, one.bytes(SUBSCRIPTION))),
                    rebalance == -1 ? session : rebalance, session);
            member.assignment = one.bytes(ASSIGNMENT);
            members.add(member);
        }
        String type = saved.string(PROTOCOL_TYPE);
        group.restore(type.isEmpty() ? null : type, protocol, saved.int32(GENERATION), saved.string(LEADER_MEMBER),
                saved.int64(CURRENT_STATE_TIMESTAMP), members);
    }

    private static Struct read(int version, Schema schema, ByteBuffer bytes) {
        return Codec.read(schema, version, bytes.duplicate().position(Short.BYTES), Spans.NONE);
    }
}
