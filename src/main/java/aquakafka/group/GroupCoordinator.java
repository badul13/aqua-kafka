package aquakafka.group;

import static aquakafka.protocol.FieldNames.*;
import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.replica.Replica;
import aquakafka.util.BackgroundTimer;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * 컨슈머 그룹을 맡는 곳 - 그룹 이름으로 __consumer_offsets 파티션을 고르고 거기서 처리 (GroupCoordinatorService)
 * 처리 스레드 여럿이 동시에 호출 - 파티션이 다르면 서로 기다리지 않음
 */
public final class GroupCoordinator implements AutoCloseable {

    private static final String CLASSIC = "classic";
    private static final int GROUP_NOT_FOUND_VERSION = 6;
    private static final int PROTOCOL_REQUIRED_VERSION = 5;
    private static final long STOP_SECONDS = 5;

    /**
     * __consumer_offsets 중 이 브로커가 맡은 파티션
     *
     * @param partitions 그룹을 나누는 파티션 수 - 토픽이 없으면 0
     */
    private record Shards(int partitions, Map<Integer, GroupShard> led) {

        private static final Shards NONE = new Shards(0, Map.of());

        /** 음수 해시의 절댓값, 뒤집을 수 없는 최솟값은 0 (Utils.abs) */
        Optional<Integer> partitionOf(String groupId) {
            int hash = groupId.hashCode();
            return partitions == 0 ? Optional.empty()
                    : Optional.of((hash == Integer.MIN_VALUE ? 0 : Math.abs(hash)) % partitions);
        }

        Optional<GroupShard> of(String groupId) {
            return partitionOf(groupId).map(led::get);
        }
    }

    private final GroupConfig config;
    private final ScheduledExecutorService scheduler;
    /** 저장된 그룹을 불러오는 스레드 - 오래 걸려도 다른 토픽의 리더 교체를 막지 않게 따로 */
    private final ExecutorService loader;
    private volatile Shards shards = Shards.NONE;

    public GroupCoordinator(GroupConfig config) {
        this.config = config;
        scheduler = BackgroundTimer.create("group-timer");
        loader = BackgroundTimer.create("group-loader");
    }

    public GroupConfig config() {
        return config;
    }

    /**
     * 맡을 파티션이 바뀔 때마다 - 새로 맡은 것은 불러오기 시작하고, 더는 맡지 않는 것은 내려놓음
     *
     * @param partitions __consumer_offsets 의 파티션 수
     * @param led        그중 맡은 것 - 파티션 번호 → 사본
     */
    public void open(int partitions, Map<Integer, Replica> led) {
        Map<Integer, GroupShard> before = shards.led;
        Map<Integer, GroupShard> opened = new HashMap<>();
        led.forEach((partition, replica) -> {
            GroupShard shard = before.get(partition);
            if (shard == null || shard.closed()) {
                shard = new GroupShard(replica, config, scheduler);
                loader.execute(shard::load);
            }
            opened.put(partition, shard);
        });
        before.forEach((partition, shard) -> {
            if (!led.containsKey(partition)) {
                shard.close();
            }
        });
        // 도중에 늘려도 저장된 그룹을 찾던 자리는 그대로 - 새 수는 다시 켠 뒤부터 (GroupCoordinatorService.startup)
        shards = new Shards(shards.partitions == 0 ? partitions : shards.partitions, opened);
    }

    /** __consumer_offsets 가 지워짐 - 저장된 그룹도 모두 없어짐 */
    public void clear() {
        shards.led.values().forEach(GroupShard::close);
        shards = Shards.NONE;
    }

    /**
     * 지워진 토픽에서 읽은 자리 지우기 - 같은 이름으로 다시 만든 토픽이 이어받지 않게 (onTopicsDeleted)
     *
     * @param deleted 토픽 이름 → 번호
     */
    public void forgetTopics(Map<String, UUID> deleted) {
        shards.led.values().forEach(shard -> shard.forgetTopics(deleted));
    }

    /** 하던 저장은 마저 하고 멈춤 - 쓰는 중에 끊으면 파일이 닫혀 버림 */
    @Override
    public void close() {
        shards.led.values().forEach(GroupShard::close);
        loader.shutdown();
        scheduler.shutdown();
        try {
            loader.awaitTermination(STOP_SECONDS, TimeUnit.SECONDS);
            scheduler.awaitTermination(STOP_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 그룹을 맡은 파티션에서 - 맡지 않았거나 아직 불러오는 중이면 refused */
    private <T> T on(String groupId, Function<GroupShard, T> work, Function<ErrorCode, T> refused) {
        return shards.of(groupId).map(shard -> shard.on(work, refused))
                .orElseGet(() -> refused.apply(ErrorCode.NOT_COORDINATOR));
    }

    /** 저장하는 일 - 모든 사본에 저장된 뒤에 응답 */
    private <T> CompletableFuture<T> write(String groupId, Function<GroupShard, T> work,
                                           Function<ErrorCode, T> failed) {
        return on(groupId, shard -> shard.afterCommit(work.apply(shard), failed),
                refusal -> completedFuture(failed.apply(refusal)));
    }

    /** 그룹이 저장되는 __consumer_offsets 파티션 - 토픽이 없으면 없음 */
    public Optional<Integer> partitionOf(String groupId) {
        return shards.partitionOf(groupId);
    }

    private static Struct failed(ErrorCode error) {
        return new Struct().error(error);
    }

    /** @param clientHost 멤버 정보에 남는 주소 */
    public CompletableFuture<Struct> join(int version, String clientId, String clientHost, Struct request) {
        String groupId = request.string(GROUP_ID);
        int session = request.int32(SESSION_TIMEOUT_MS);
        CompletableFuture<Struct> response;
        if (groupId.isEmpty()) {
            response = completedFuture(failed(ErrorCode.INVALID_GROUP_ID).set(MEMBER_ID, request.string(MEMBER_ID)));
        } else if (session < config.minSessionTimeout() || session > config.maxSessionTimeout()) {
            response = completedFuture(failed(ErrorCode.INVALID_SESSION_TIMEOUT)
                    .set(MEMBER_ID, request.string(MEMBER_ID)));
        } else {
            response = on(groupId, shard -> shard.membership.join(version, clientId, clientHost, request),
                    refusal -> completedFuture(failed(refusal)));
        }
        return response.thenApply(joined -> namedFor(version, joined));
    }

    /** 나누는 방식이 없을 때의 표기 - v7 부터 null, 그 전은 빈 문자열 */
    private static Struct namedFor(int version, Struct joined) {
        return joined.string(PROTOCOL_NAME) != null ? joined : joined.set(PROTOCOL_NAME, version < 7 ? "" : null);
    }

    public CompletableFuture<Struct> sync(int version, Struct request) {
        if (version >= PROTOCOL_REQUIRED_VERSION
                && (request.string(PROTOCOL_TYPE) == null || request.string(PROTOCOL_NAME) == null)) {
            return completedFuture(failed(ErrorCode.INCONSISTENT_GROUP_PROTOCOL));
        }
        if (request.string(GROUP_ID).isEmpty()) {
            return completedFuture(failed(ErrorCode.INVALID_GROUP_ID));
        }
        return on(request.string(GROUP_ID), shard -> shard.membership.sync(request),
                refusal -> completedFuture(failed(refusal)));
    }

    /** 불러오는 중이면 멤버인지 아직 모름 - 일단 괜찮다고 답해 나가지 않게 */
    public Struct heartbeat(Struct request) {
        return failed(request.string(GROUP_ID).isEmpty() ? ErrorCode.INVALID_GROUP_ID
                : on(request.string(GROUP_ID), shard -> shard.membership.heartbeat(request),
                refusal -> refusal == ErrorCode.COORDINATOR_LOAD_IN_PROGRESS ? ErrorCode.NONE : refusal));
    }

    /** @param request Members 목록이 있는 모양 */
    public CompletableFuture<Struct> leave(Struct request) {
        if (request.string(GROUP_ID).isEmpty()) {
            return completedFuture(failed(ErrorCode.INVALID_GROUP_ID));
        }
        return write(request.string(GROUP_ID),
                shard -> failed(ErrorCode.NONE).set(MEMBERS, shard.membership.leave(request)),
                GroupCoordinator::failed);
    }

    /**
     * @param request 있는 토픽과 파티션만
     * @return 요청과 같은 모양의 토픽 목록
     */
    public CompletableFuture<List<Struct>> commit(int version, Struct request) {
        return write(request.string(GROUP_ID), shard -> shard.offsets.commit(version, request),
                error -> Offsets.answer(request, error));
    }

    /**
     * 앞서 커밋한 것이 모든 사본에 저장된 뒤에 응답 - 나중에 사라질 수 있는 자리를 알려 주지 않게
     *
     * @param topics null 이면 커밋한 것 전부
     * @return 그룹 전체가 거절되면 ErrorCode 만
     */
    public CompletableFuture<Struct> fetch(String groupId, List<Struct> topics) {
        return write(groupId, shard -> failed(ErrorCode.NONE).set(TOPICS, shard.offsets.fetch(groupId, topics)),
                GroupCoordinator::failed);
    }

    /** @param topics 있는 토픽과 파티션만 */
    public CompletableFuture<Struct> deleteOffsets(String groupId, List<Struct> topics) {
        if (groupId.isEmpty()) {
            return completedFuture(failed(ErrorCode.INVALID_GROUP_ID));
        }
        return write(groupId, shard -> shard.offsets.delete(groupId, topics), GroupCoordinator::failed);
    }

    /** @return 그룹마다 하나 - 같은 이름은 한 번만 */
    public CompletableFuture<List<Struct>> deleteGroups(List<String> groupIds) {
        return all(new LinkedHashSet<>(groupIds).stream()
                .map(id -> write(id, shard -> shard.offsets.deleteGroup(id), Function.identity())
                        .thenApply(error -> failed(error).set(GROUP_ID, id))).toList());
    }

    /** 순서대로 모아 하나로 */
    public static <T> CompletableFuture<List<T>> all(List<CompletableFuture<T>> futures) {
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(done -> futures.stream().map(CompletableFuture::join).toList());
    }

    public List<Struct> describe(int version, List<String> groupIds) {
        return groupIds.stream().map(id -> on(id, shard -> shard.find(id).map(GroupCoordinator::describe)
                .orElseGet(() -> notFound(version, id)), GroupCoordinator::failed).set(GROUP_ID, id)).toList();
    }

    private static Struct notFound(int version, String id) {
        return version < GROUP_NOT_FOUND_VERSION ? failed(ErrorCode.NONE).set(GROUP_STATE, "Dead")
                : failed(ErrorCode.GROUP_ID_NOT_FOUND).set(GROUP_STATE, "Dead")
                .set(ERROR_MESSAGE, "Group " + id + " not found.");
    }

    private static Struct describe(Group group) {
        // 구독 정보와 나누는 방식은 정해진 뒤에만
        boolean stable = group.in(GroupState.STABLE);
        List<Struct> members = group.members().stream().map(member -> new Struct().set(MEMBER_ID, member.id)
                .set(GROUP_INSTANCE_ID, member.instanceId).set(CLIENT_ID, member.clientId)
                .set(CLIENT_HOST, member.clientHost)
                .set(MEMBER_METADATA, stable ? member.metadata(group.protocol()) : Member.NOTHING)
                .set(MEMBER_ASSIGNMENT, member.assignment)).toList();
        return failed(ErrorCode.NONE).set(GROUP_STATE, group.state().toString())
                .set(PROTOCOL_TYPE, group.protocolType() == null ? "" : group.protocolType())
                .set(PROTOCOL_DATA, stable ? group.protocol() : "").set(MEMBERS, members);
    }

    /** @param states 단계 이름, types 그룹 종류 - 둘 다 대소문자 무시, 비어 있으면 전부 */
    public Struct list(List<String> states, List<String> types) {
        if (shards.led.values().stream().anyMatch(GroupShard::loading)) {
            return failed(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS).set(GROUPS, List.of());
        }
        boolean none = !types.isEmpty() && types.stream().noneMatch(CLASSIC::equalsIgnoreCase);
        List<String> wanted = states.stream().map(state -> state.trim().toLowerCase(Locale.ROOT)).toList();
        List<Struct> groups = none ? List.of() : each(group -> wanted.isEmpty()
                || wanted.contains(group.state().toString().toLowerCase(Locale.ROOT)), GroupCoordinator::listed);
        return failed(ErrorCode.NONE).set(GROUPS, groups.stream()
                .sorted(Comparator.comparing(group -> group.string(GROUP_ID))).toList());
    }

    private static Struct listed(Group group) {
        return new Struct().set(GROUP_ID, group.id)
                .set(PROTOCOL_TYPE, group.protocolType() == null ? "" : group.protocolType())
                .set(GROUP_STATE, group.state().toString()).set(GROUP_TYPE, CLASSIC);
    }

    /** 이름순 */
    public List<GroupInfo> groups() {
        return each(group -> true, Group::info).stream().sorted(Comparator.comparing(GroupInfo::id)).toList();
    }

    private <T> List<T> each(Predicate<Group> wanted, Function<Group, T> view) {
        List<T> results = new ArrayList<>();
        shards.led.values().forEach(shard -> results.addAll(shard.on(
                loaded -> loaded.groups().stream().filter(wanted).map(view).toList(), refusal -> List.of())));
        return results;
    }
}
