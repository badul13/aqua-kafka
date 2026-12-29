package aquakafka.group;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.KeyValue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** 그룹이 어디까지 읽었는지 - 커밋·조회·삭제·만료 (OffsetMetadataManager) */
final class Offsets {

    /** offset.metadata.max.bytes 기본값 - 실제로는 글자 수 */
    private static final int MAX_METADATA = 4096;
    /** 없는 그룹을 없다고 답하는 첫 버전 */
    private static final int GROUP_NOT_FOUND_VERSION = 9;
    /** 브로커가 알아서 지우는 것을 저장하는 묶음의 크기 - 배치 하나의 상한에 걸리지 않게 */
    private static final int MAX_REMOVALS = 1000;
    private static final long NONE = -1;

    private static final Timers.Key EXPIRY = new Timers.Key(Timers.Kind.EXPIRY, "", "");

    private record Change(String topic, int partition, CommittedOffset offset) {
    }

    private record Place(String topic, int partition) {
    }

    private final GroupShard shard;

    Offsets(GroupShard shard) {
        this.shard = shard;
    }

    /** @return 요청과 같은 모양의 토픽 목록 */
    List<Struct> commit(int version, Struct request) {
        String groupId = request.string(GROUP_ID);
        boolean known = shard.find(groupId).isPresent();
        int generation = request.int32(GENERATION_ID_OR_MEMBER_EPOCH);
        if (!known && generation >= 0) {
            return answer(request, version >= GROUP_NOT_FOUND_VERSION ? ErrorCode.GROUP_ID_NOT_FOUND
                    : ErrorCode.ILLEGAL_GENERATION);
        }
        // 멤버 없이 오프셋만 저장하면 여기서 만듦 - 파티션을 직접 고른 소비자
        Group group = shard.findOrCreate(groupId);
        String memberId = request.string(MEMBER_ID);
        ErrorCode problem = checkCommit(group, generation, memberId, request.string(GROUP_INSTANCE_ID));
        if (problem != ErrorCode.NONE) {
            return answer(request, problem);
        }
        group.member(memberId).ifPresent(member -> shard.membership.awaitHeartbeat(group, member));
        List<Change> changes = changes(request);
        List<KeyValue> records = changes.stream().map(change ->
                GroupRecords.offset(groupId, change.topic, change.partition, change.offset)).toList();
        ErrorCode saved = records.isEmpty() ? ErrorCode.NONE : shard.write(records);
        if (saved != ErrorCode.NONE) {
            if (!known) {
                shard.remove(group);
            }
            return answer(request, saved);
        }
        changes.forEach(change -> group.commit(change.topic, change.partition, change.offset));
        return answer(request, ErrorCode.NONE);
    }

    private static ErrorCode checkCommit(Group group, int generation, String memberId, String instanceId) {
        if (generation < 0 && group.in(GroupState.EMPTY)) {
            return ErrorCode.NONE;
        }
        if (generation < 0 && memberId.isEmpty() && instanceId == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        ErrorCode problem = Membership.check(group, memberId, instanceId);
        if (problem != ErrorCode.NONE) {
            return problem;
        }
        if (generation != group.generation()) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        return group.in(GroupState.COMPLETING_REBALANCE) ? ErrorCode.REBALANCE_IN_PROGRESS : ErrorCode.NONE;
    }

    /** 메모가 너무 긴 것은 제외 */
    private static List<Change> changes(Struct request) {
        long now = System.currentTimeMillis();
        long retention = request.int64(RETENTION_TIME_MS);
        List<Change> changes = new ArrayList<>();
        for (Struct topic : request.structs(TOPICS)) {
            for (Struct partition : topic.structs(PARTITIONS)) {
                String metadata = partition.string(COMMITTED_METADATA);
                if (!tooLong(metadata)) {
                    changes.add(new Change(topic.string(NAME), partition.int32(PARTITION_INDEX),
                            new CommittedOffset(partition.int64(COMMITTED_OFFSET),
                                    partition.int32(COMMITTED_LEADER_EPOCH), metadata == null ? "" : metadata, now,
                                    retention == NONE ? NONE : now + retention, topic.uuid(TOPIC_ID))));
                }
            }
        }
        return changes;
    }

    private static boolean tooLong(String metadata) {
        return metadata != null && metadata.length() > MAX_METADATA;
    }

    /** @param error 요청 전체의 결과 - 메모가 너무 긴 파티션은 성공한 요청에서도 따로 거절 */
    static List<Struct> answer(Struct request, ErrorCode error) {
        return request.structs(TOPICS).stream().map(topic -> new Struct()
                .set(NAME, topic.string(NAME)).set(TOPIC_ID, topic.uuid(TOPIC_ID))
                .set(PARTITIONS, topic.structs(PARTITIONS).stream()
                        .map(partition -> new Struct().set(PARTITION_INDEX, partition.int32(PARTITION_INDEX))
                                .error(error == ErrorCode.NONE && tooLong(partition.string(COMMITTED_METADATA))
                                        ? ErrorCode.OFFSET_METADATA_TOO_LARGE : error))
                        .toList())).toList();
    }

    /** @param topics null 이면 커밋한 것 전부 */
    List<Struct> fetch(String groupId, List<Struct> topics) {
        Optional<Group> group = shard.find(groupId);
        List<Struct> results = new ArrayList<>();
        if (topics == null) {
            group.map(Group::offsets).orElse(Map.of()).forEach((topic, partitions) -> results.add(new Struct()
                    .set(NAME, topic).set(PARTITIONS, partitions.entrySet().stream()
                            .map(entry -> found(entry.getKey(), entry.getValue())).toList())));
            return results;
        }
        for (Struct topic : topics) {
            String name = topic.string(NAME);
            UUID id = topic.has(TOPIC_ID) ? topic.uuid(TOPIC_ID) : Uuids.ZERO;
            List<Struct> partitions = new ArrayList<>();
            for (int partition : topic.int32s(PARTITION_INDEXES)) {
                partitions.add(group.flatMap(one -> one.offset(name, partition))
                        .filter(offset -> !recreated(offset.topicId(), id))
                        .map(offset -> found(partition, offset)).orElseGet(() -> unknown(partition)));
            }
            results.add(topic.only(NAME, TOPIC_ID).set(PARTITIONS, partitions));
        }
        return results;
    }

    /** 같은 이름으로 다시 만든 토픽 - 옛 토픽에서 커밋한 자리는 뜻이 없음 */
    private static boolean recreated(UUID committed, UUID asked) {
        return !committed.equals(Uuids.ZERO) && !asked.equals(Uuids.ZERO) && !committed.equals(asked);
    }

    private static Struct found(int partition, CommittedOffset offset) {
        return new Struct().error(ErrorCode.NONE).set(PARTITION_INDEX, partition)
                .set(COMMITTED_OFFSET, offset.offset()).set(COMMITTED_LEADER_EPOCH, offset.leaderEpoch())
                .set(OFFSET_METADATA, offset.metadata());
    }

    /** 커밋한 적 없는 파티션 */
    static Struct unknown(int partition) {
        return new Struct().error(ErrorCode.NONE).set(PARTITION_INDEX, partition).set(COMMITTED_OFFSET, NONE)
                .set(COMMITTED_LEADER_EPOCH, -1).set(OFFSET_METADATA, "");
    }

    /**
     * @param topics 있는 토픽과 파티션만
     * @return 그룹 전체가 거절되면 ErrorCode 만
     */
    Struct delete(String groupId, List<Struct> topics) {
        return shard.find(groupId).map(group -> delete(group, topics))
                .orElseGet(() -> new Struct().error(ErrorCode.GROUP_ID_NOT_FOUND));
    }

    private Struct delete(Group group, List<Struct> topics) {
        if (!group.in(GroupState.EMPTY) && !group.consumes()) {
            // 소비자가 아니면 어느 토픽을 쓰는지 알 수 없음
            return new Struct().error(ErrorCode.NON_EMPTY_GROUP);
        }
        List<Struct> results = new ArrayList<>();
        List<Place> removed = new ArrayList<>();
        for (Struct topic : topics) {
            String name = topic.string(NAME);
            boolean reading = group.subscribes(name);
            List<Struct> partitions = new ArrayList<>();
            for (Struct partition : topic.structs(PARTITIONS)) {
                int index = partition.int32(PARTITION_INDEX);
                partitions.add(new Struct().set(PARTITION_INDEX, index)
                        .error(reading ? ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC : ErrorCode.NONE));
                if (!reading && group.offset(name, index).isPresent()) {
                    removed.add(new Place(name, index));
                }
            }
            results.add(new Struct().set(NAME, name).set(PARTITIONS, partitions));
        }
        ErrorCode saved = forget(group, removed, false);
        return saved != ErrorCode.NONE ? new Struct().error(saved)
                : new Struct().error(ErrorCode.NONE).set(TOPICS, results);
    }

    /** 그룹과 오프셋 전부 삭제 - 멤버가 있으면 거절 */
    ErrorCode deleteGroup(String groupId) {
        return shard.find(groupId).map(this::deleteGroup).orElse(ErrorCode.GROUP_ID_NOT_FOUND);
    }

    private ErrorCode deleteGroup(Group group) {
        if (!group.in(GroupState.EMPTY)) {
            return ErrorCode.NON_EMPTY_GROUP;
        }
        List<Place> all = new ArrayList<>();
        group.offsets().forEach((topic, partitions) ->
                partitions.keySet().forEach(partition -> all.add(new Place(topic, partition))));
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
        List<Place> expired = new ArrayList<>();
        int[] left = {0};
        group.offsets().forEach((topic, partitions) -> partitions.forEach((partition, offset) -> {
            if (expired(group, topic, offset, now)) {
                expired.add(new Place(topic, partition));
            } else {
                left[0]++;
            }
        }));
        forgetInParts(group, expired, left[0] == 0 && group.in(GroupState.EMPTY));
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

    /** 지워진 토픽에서 커밋한 자리 - 그룹은 비어도 그대로 (OffsetMetadataManager.onTopicsDeleted) */
    void forgetTopics(Map<String, UUID> deleted) {
        for (Group group : List.copyOf(shard.groups())) {
            List<Place> removed = new ArrayList<>();
            deleted.forEach((topic, id) -> group.offsets().getOrDefault(topic, Map.of())
                    .forEach((partition, offset) -> {
                        if (!recreated(offset.topicId(), id)) {
                            removed.add(new Place(topic, partition));
                        }
                    }));
            forgetInParts(group, removed, false);
        }
    }

    /** 저장하지 못하면 거기까지 */
    private void forgetInParts(Group group, List<Place> removed, boolean whole) {
        ErrorCode saved;
        int from = 0;
        do {
            int to = Math.min(from + MAX_REMOVALS, removed.size());
            saved = forget(group, removed.subList(from, to), whole && to == removed.size());
            from = to;
        } while (saved == ErrorCode.NONE && from < removed.size());
    }

    /** @param whole 그룹까지 삭제 */
    private ErrorCode forget(Group group, List<Place> removed, boolean whole) {
        List<KeyValue> records = new ArrayList<>();
        removed.forEach(place -> records.add(GroupRecords.offsetRemoved(group.id, place.topic, place.partition)));
        if (whole) {
            records.add(GroupRecords.groupRemoved(group.id));
        }
        ErrorCode saved = records.isEmpty() ? ErrorCode.NONE : shard.write(records);
        if (saved == ErrorCode.NONE) {
            removed.forEach(place -> group.forget(place.topic, place.partition));
            if (whole) {
                shard.remove(group);
            }
        }
        return saved;
    }
}
