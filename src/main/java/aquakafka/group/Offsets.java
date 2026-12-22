package aquakafka.group;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.KeyValue;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** 그룹이 어디까지 읽었는지 - 커밋·조회·삭제·만료 (OffsetMetadataManager) */
final class Offsets {

    /** offset.metadata.max.bytes 기본값 - 실제로는 글자 수 */
    private static final int MAX_METADATA = 4096;
    /** 없는 그룹을 없다고 답하는 첫 버전 */
    private static final int GROUP_NOT_FOUND_VERSION = 9;
    /** 만료를 저장하는 묶음의 크기 - 배치 하나의 상한에 걸리지 않게 */
    private static final int MAX_REMOVALS = 1000;
    private static final long NONE = -1;

    private static final Timers.Key EXPIRY = new Timers.Key(Timers.Kind.EXPIRY, "", "");

    /** @param offset 메모가 너무 길면 null */
    private record Change(String topic, int partition, CommittedOffset offset) {
    }

    private final GroupShard shard;

    Offsets(GroupShard shard) {
        this.shard = shard;
    }

    /** @return 요청과 같은 모양의 토픽 목록 */
    List<Struct> commit(int version, Struct request) {
        String groupId = request.string("GroupId");
        Group group = shard.find(groupId);
        Group created = null;
        int generation = request.int32("GenerationIdOrMemberEpoch");
        if (group == null) {
            if (generation >= 0) {
                return answer(request, version >= GROUP_NOT_FOUND_VERSION ? ErrorCode.GROUP_ID_NOT_FOUND
                        : ErrorCode.ILLEGAL_GENERATION);
            }
            // 멤버 없이 오프셋만 저장하는 용도 - 파티션을 직접 고른 소비자
            created = group = shard.findOrCreate(groupId);
        }
        String memberId = request.string("MemberId");
        ErrorCode problem = checkCommit(group, generation, memberId, request.string("GroupInstanceId"));
        if (problem != null) {
            return answer(request, problem);
        }
        Member member = group.member(memberId);
        if (member != null) {
            shard.membership.awaitHeartbeat(group, member);
        }
        List<Change> changes = changes(request);
        List<KeyValue> records = changes.stream().filter(change -> change.offset != null)
                .map(change -> GroupRecords.offset(groupId, change.topic, change.partition, change.offset)).toList();
        ErrorCode saved = records.isEmpty() ? ErrorCode.NONE : shard.write(records);
        if (saved != ErrorCode.NONE) {
            if (created != null) {
                shard.remove(created);
            }
            return answer(request, saved);
        }
        for (Change change : changes) {
            if (change.offset != null) {
                group.commit(change.topic, change.partition, change.offset);
            }
        }
        return answer(request, ErrorCode.NONE);
    }

    /** @return 문제없으면 null */
    private static ErrorCode checkCommit(Group group, int generation, String memberId, String instanceId) {
        if (generation < 0 && group.in(GroupState.EMPTY)) {
            return null;
        }
        if (generation < 0 && memberId.isEmpty() && instanceId == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        ErrorCode problem = Membership.check(group, memberId, instanceId);
        if (problem != null) {
            return problem;
        }
        if (generation != group.generation()) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        return group.in(GroupState.COMPLETING_REBALANCE) ? ErrorCode.REBALANCE_IN_PROGRESS : null;
    }

    private static List<Change> changes(Struct request) {
        long now = System.currentTimeMillis();
        long retention = request.int64("RetentionTimeMs");
        List<Change> changes = new ArrayList<>();
        for (Struct topic : request.structs("Topics")) {
            for (Struct partition : topic.structs("Partitions")) {
                String metadata = partition.string("CommittedMetadata");
                changes.add(new Change(topic.string("Name"), partition.int32("PartitionIndex"),
                        tooLong(metadata) ? null : new CommittedOffset(partition.int64("CommittedOffset"),
                                partition.int32("CommittedLeaderEpoch"), metadata == null ? "" : metadata, now,
                                retention == NONE ? NONE : now + retention, topic.uuid("TopicId"))));
            }
        }
        return changes;
    }

    private static boolean tooLong(String metadata) {
        return metadata != null && metadata.length() > MAX_METADATA;
    }

    /** @param error 요청 전체의 결과 - 메모가 너무 긴 파티션은 성공한 요청에서도 따로 거절 */
    static List<Struct> answer(Struct request, ErrorCode error) {
        return request.structs("Topics").stream().map(topic -> new Struct()
                .set("Name", topic.string("Name")).set("TopicId", topic.uuid("TopicId"))
                .set("Partitions", topic.structs("Partitions").stream()
                        .map(partition -> new Struct().set("PartitionIndex", partition.int32("PartitionIndex"))
                                .error(error == ErrorCode.NONE && tooLong(partition.string("CommittedMetadata"))
                                        ? ErrorCode.OFFSET_METADATA_TOO_LARGE : error))
                        .toList())).toList();
    }

    /** @param topics null 이면 커밋한 것 전부 */
    List<Struct> fetch(String groupId, List<Struct> topics) {
        Group group = shard.find(groupId);
        List<Struct> results = new ArrayList<>();
        if (topics == null) {
            if (group != null) {
                group.offsets().forEach((topic, partitions) -> results.add(new Struct().set("Name", topic)
                        .set("Partitions", partitions.entrySet().stream()
                                .map(entry -> found(entry.getKey(), entry.getValue())).toList())));
            }
            return results;
        }
        for (Struct topic : topics) {
            String name = topic.string("Name");
            UUID id = topic.has("TopicId") ? topic.uuid("TopicId") : Uuids.ZERO;
            List<Struct> partitions = new ArrayList<>();
            for (int partition : topic.int32s("PartitionIndexes")) {
                CommittedOffset offset = group == null ? null : group.offset(name, partition);
                partitions.add(offset == null || recreated(offset.topicId(), id) ? unknown(partition)
                        : found(partition, offset));
            }
            results.add(topic.only("Name", "TopicId").set("Partitions", partitions));
        }
        return results;
    }

    /** 같은 이름으로 다시 만든 토픽 - 옛 토픽에서 커밋한 자리는 뜻이 없음 */
    private static boolean recreated(UUID committed, UUID asked) {
        return !committed.equals(Uuids.ZERO) && !asked.equals(Uuids.ZERO) && !committed.equals(asked);
    }

    private static Struct found(int partition, CommittedOffset offset) {
        return new Struct().error(ErrorCode.NONE).set("PartitionIndex", partition)
                .set("CommittedOffset", offset.offset()).set("CommittedLeaderEpoch", offset.leaderEpoch())
                .set("Metadata", offset.metadata());
    }

    /** 커밋한 적 없는 파티션 */
    static Struct unknown(int partition) {
        return new Struct().error(ErrorCode.NONE).set("PartitionIndex", partition).set("CommittedOffset", NONE)
                .set("CommittedLeaderEpoch", -1).set("Metadata", "");
    }

    /**
     * @param topics 있는 토픽과 파티션만
     * @return 그룹 전체가 거절되면 ErrorCode 만
     */
    Struct delete(String groupId, List<Struct> topics) {
        Group group = shard.find(groupId);
        if (group == null) {
            return new Struct().error(ErrorCode.GROUP_ID_NOT_FOUND);
        }
        if (!group.in(GroupState.EMPTY) && !group.consumes()) {
            // 소비자가 아니면 어느 토픽을 쓰는지 알 수 없음
            return new Struct().error(ErrorCode.NON_EMPTY_GROUP);
        }
        List<Struct> results = new ArrayList<>();
        List<Change> removed = new ArrayList<>();
        for (Struct topic : topics) {
            String name = topic.string("Name");
            boolean reading = group.subscribes(name);
            List<Struct> partitions = new ArrayList<>();
            for (Struct partition : topic.structs("Partitions")) {
                int index = partition.int32("PartitionIndex");
                partitions.add(new Struct().set("PartitionIndex", index)
                        .error(reading ? ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC : ErrorCode.NONE));
                if (!reading && group.offset(name, index) != null) {
                    removed.add(new Change(name, index, null));
                }
            }
            results.add(new Struct().set("Name", name).set("Partitions", partitions));
        }
        ErrorCode saved = forget(group, removed, false);
        return saved != ErrorCode.NONE ? new Struct().error(saved)
                : new Struct().error(ErrorCode.NONE).set("Topics", results);
    }

    /** 그룹과 오프셋 전부 삭제 - 멤버가 있으면 거절 */
    ErrorCode deleteGroup(String groupId) {
        Group group = shard.find(groupId);
        if (group == null) {
            return ErrorCode.GROUP_ID_NOT_FOUND;
        }
        if (!group.in(GroupState.EMPTY)) {
            return ErrorCode.NON_EMPTY_GROUP;
        }
        List<Change> all = new ArrayList<>();
        group.offsets().forEach((topic, partitions) ->
                partitions.keySet().forEach(partition -> all.add(new Change(topic, partition, null))));
        return forget(group, all, true);
    }

    /** 주기적으로 - 한 번이 실패해도 다음 차례에 다시 */
    void scheduleExpiry() {
        shard.timers.start(EXPIRY, shard.config.offsetsCheck(), () -> {
            long now = System.currentTimeMillis();
            List.copyOf(shard.groups()).forEach(group -> expire(group, now));
            scheduleExpiry();
        });
    }

    private void expire(Group group, long now) {
        List<Change> expired = new ArrayList<>();
        int[] left = {0};
        group.offsets().forEach((topic, partitions) -> partitions.forEach((partition, offset) -> {
            if (expired(group, topic, offset, now)) {
                expired.add(new Change(topic, partition, null));
            } else {
                left[0]++;
            }
        }));
        boolean unused = left[0] == 0 && group.in(GroupState.EMPTY);
        while (unused || !expired.isEmpty()) {
            List<Change> part = expired.subList(0, Math.min(expired.size(), MAX_REMOVALS));
            boolean last = part.size() == expired.size();
            if (forget(group, part, unused && last) != ErrorCode.NONE || last) {
                return;
            }
            part.clear();
        }
    }

    private boolean expired(Group group, String topic, CommittedOffset offset, long now) {
        boolean empty = group.in(GroupState.EMPTY);
        boolean simple = group.protocolType() == null;
        // 멤버가 있으면 구독을 끊은 토픽만 - 구독을 모르면 지우지 않음
        if (!simple && !empty && !(group.knowsSubscribed() && group.in(GroupState.STABLE))
                || group.subscribes(topic)) {
            return false;
        }
        if (offset.expiresAt() != NONE) {
            return now >= offset.expiresAt();
        }
        long since = !simple && empty && group.stateSince() != NONE ? group.stateSince() : offset.committedAt();
        return now - since >= shard.config.offsetsRetention();
    }

    /** @param whole 그룹까지 삭제 */
    private ErrorCode forget(Group group, List<Change> removed, boolean whole) {
        List<KeyValue> records = new ArrayList<>();
        removed.forEach(change -> records.add(GroupRecords.offsetRemoved(group.id, change.topic, change.partition)));
        if (whole) {
            records.add(GroupRecords.groupRemoved(group.id));
        }
        ErrorCode saved = records.isEmpty() ? ErrorCode.NONE : shard.write(records);
        if (saved == ErrorCode.NONE) {
            removed.forEach(change -> group.forget(change.topic, change.partition));
            if (whole) {
                shard.remove(group);
            }
        }
        return saved;
    }
}
