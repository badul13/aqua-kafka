package aquakafka.group;

import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * 컨슈머 그룹을 맡는 곳 - 그룹 이름으로 __consumer_offsets 파티션을 고르고 거기서 처리 (GroupCoordinatorService)
 * 처리 스레드 여럿이 동시에 호출 - 파티션이 다르면 서로 기다리지 않음
 */
public final class GroupCoordinator implements AutoCloseable {

    private static final String CLASSIC = "classic";
    private static final int GROUP_NOT_FOUND_VERSION = 6;
    private static final int PROTOCOL_REQUIRED_VERSION = 5;
    private static final long STOP_SECONDS = 5;

    private final GroupConfig config;
    private final ScheduledThreadPoolExecutor scheduler;
    /** __consumer_offsets 의 파티션마다 하나 - 읽지 못한 파티션은 null, 토픽이 없으면 빈 배열 */
    private volatile GroupShard[] shards = {};

    public GroupCoordinator(GroupConfig config) {
        this.config = config;
        scheduler = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "group-timer");
            thread.setDaemon(true);
            return thread;
        }, new ScheduledThreadPoolExecutor.DiscardPolicy());
        // 하트비트마다 새로 걸어 취소된 것이 쌓임
        scheduler.setRemoveOnCancelPolicy(true);
    }

    public GroupConfig config() {
        return config;
    }

    /** __consumer_offsets 가 생겼거나 저장된 것을 열었을 때 - 저장된 그룹까지 불러온 뒤 요청을 받음 */
    public void open(List<PartitionLog> logs) {
        GroupShard[] opened = new GroupShard[logs.size()];
        for (int i = 0; i < opened.length; i++) {
            GroupShard shard = new GroupShard(logs.get(i), config, scheduler);
            try {
                synchronized (shard) {
                    shard.load();
                }
                opened[i] = shard;
            } catch (IOException | RuntimeException e) {
                System.err.printf("[aqua-kafka] %s 읽기 실패 - 여기 저장된 그룹은 사용 불가: %s%n", logs.get(i), e);
            }
        }
        shards = opened;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        try {
            scheduler.awaitTermination(STOP_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 그룹을 맡은 파티션의 락 안에서 - 맡은 곳이 없으면 missing */
    private <T> T on(String groupId, Function<GroupShard, T> work, Supplier<T> missing) {
        GroupShard[] shards = this.shards;
        GroupShard shard = shards.length == 0 ? null : shards[partitionOf(groupId, shards.length)];
        if (shard == null) {
            return missing.get();
        }
        synchronized (shard) {
            return work.apply(shard);
        }
    }

    /** 음수 해시의 절댓값, 뒤집을 수 없는 최솟값은 0 (Utils.abs) */
    private static int partitionOf(String groupId, int partitions) {
        int hash = groupId.hashCode();
        return (hash == Integer.MIN_VALUE ? 0 : Math.abs(hash)) % partitions;
    }

    private static Struct failed(ErrorCode error) {
        return new Struct().error(error);
    }

    /** @param clientHost 멤버 정보에 남는 주소 */
    public CompletableFuture<Struct> join(int version, String clientId, String clientHost, Struct request) {
        String groupId = request.string("GroupId");
        int session = request.int32("SessionTimeoutMs");
        CompletableFuture<Struct> response;
        if (groupId.isEmpty()) {
            response = completedFuture(failed(ErrorCode.INVALID_GROUP_ID).set("MemberId", request.string("MemberId")));
        } else if (session < config.minSessionTimeout() || session > config.maxSessionTimeout()) {
            response = completedFuture(failed(ErrorCode.INVALID_SESSION_TIMEOUT)
                    .set("MemberId", request.string("MemberId")));
        } else {
            response = on(groupId, shard -> shard.membership.join(version, clientId, clientHost, request),
                    () -> completedFuture(failed(ErrorCode.NOT_COORDINATOR)));
        }
        return response.thenApply(joined -> namedFor(version, joined));
    }

    /** 나누는 방식이 없을 때의 표기 - v7 부터 null, 그 전은 빈 문자열 */
    private static Struct namedFor(int version, Struct joined) {
        return joined.string("ProtocolName") != null ? joined : joined.set("ProtocolName", version < 7 ? "" : null);
    }

    public CompletableFuture<Struct> sync(int version, Struct request) {
        if (version >= PROTOCOL_REQUIRED_VERSION
                && (request.string("ProtocolType") == null || request.string("ProtocolName") == null)) {
            return completedFuture(failed(ErrorCode.INCONSISTENT_GROUP_PROTOCOL));
        }
        if (request.string("GroupId").isEmpty()) {
            return completedFuture(failed(ErrorCode.INVALID_GROUP_ID));
        }
        return on(request.string("GroupId"), shard -> shard.membership.sync(request),
                () -> completedFuture(failed(ErrorCode.NOT_COORDINATOR)));
    }

    public Struct heartbeat(Struct request) {
        return failed(request.string("GroupId").isEmpty() ? ErrorCode.INVALID_GROUP_ID
                : on(request.string("GroupId"), shard -> shard.membership.heartbeat(request),
                () -> ErrorCode.NOT_COORDINATOR));
    }

    /** @param request Members 목록이 있는 모양 */
    public Struct leave(Struct request) {
        if (request.string("GroupId").isEmpty()) {
            return failed(ErrorCode.INVALID_GROUP_ID);
        }
        return on(request.string("GroupId"),
                shard -> failed(ErrorCode.NONE).set("Members", shard.membership.leave(request)),
                () -> failed(ErrorCode.NOT_COORDINATOR));
    }

    /**
     * @param request 있는 토픽과 파티션만
     * @return 요청과 같은 모양의 토픽 목록
     */
    public List<Struct> commit(int version, Struct request) {
        return on(request.string("GroupId"), shard -> shard.offsets.commit(version, request),
                () -> Offsets.answer(request, ErrorCode.NOT_COORDINATOR));
    }

    /**
     * @param topics null 이면 커밋한 것 전부
     * @return 그룹 전체가 거절되면 ErrorCode 만
     */
    public Struct fetch(String groupId, List<Struct> topics) {
        return on(groupId, shard -> failed(ErrorCode.NONE).set("Topics", shard.offsets.fetch(groupId, topics)),
                () -> failed(ErrorCode.NOT_COORDINATOR));
    }

    /** @param topics 있는 토픽과 파티션만 */
    public Struct deleteOffsets(String groupId, List<Struct> topics) {
        if (groupId.isEmpty()) {
            return failed(ErrorCode.INVALID_GROUP_ID);
        }
        return on(groupId, shard -> shard.offsets.delete(groupId, topics), () -> failed(ErrorCode.NOT_COORDINATOR));
    }

    /** @return 그룹마다 하나 - 같은 이름은 한 번만 */
    public List<Struct> deleteGroups(List<String> groupIds) {
        return new LinkedHashSet<>(groupIds).stream().map(id -> failed(on(id,
                shard -> shard.offsets.deleteGroup(id), () -> ErrorCode.NOT_COORDINATOR)).set("GroupId", id)).toList();
    }

    public List<Struct> describe(int version, List<String> groupIds) {
        return groupIds.stream().map(id -> on(id, shard -> describe(version, id, shard.find(id)),
                () -> failed(ErrorCode.NOT_COORDINATOR)).set("GroupId", id)).toList();
    }

    private static Struct describe(int version, String id, Group group) {
        if (group == null) {
            return version < GROUP_NOT_FOUND_VERSION ? failed(ErrorCode.NONE).set("GroupState", "Dead")
                    : failed(ErrorCode.GROUP_ID_NOT_FOUND).set("GroupState", "Dead")
                    .set("ErrorMessage", "Group " + id + " not found.");
        }
        // 구독 정보와 나누는 방식은 정해진 뒤에만
        boolean stable = group.in(GroupState.STABLE);
        List<Struct> members = group.members().stream().map(member -> new Struct().set("MemberId", member.id)
                .set("GroupInstanceId", member.instanceId).set("ClientId", member.clientId)
                .set("ClientHost", member.clientHost)
                .set("MemberMetadata", stable ? member.metadata(group.protocol()) : Member.NOTHING)
                .set("MemberAssignment", member.assignment)).toList();
        return failed(ErrorCode.NONE).set("GroupState", group.state().toString())
                .set("ProtocolType", group.protocolType() == null ? "" : group.protocolType())
                .set("ProtocolData", stable ? group.protocol() : "").set("Members", members);
    }

    /** @param states 단계 이름, types 그룹 종류 - 둘 다 대소문자 무시, 비어 있으면 전부 */
    public List<Struct> list(List<String> states, List<String> types) {
        List<String> wanted = states.stream().map(state -> state.trim().toLowerCase(Locale.ROOT)).toList();
        if (!types.isEmpty() && types.stream().noneMatch(CLASSIC::equalsIgnoreCase)) {
            return List.of();
        }
        return each(group -> !wanted.isEmpty() && !wanted.contains(group.state().toString().toLowerCase(Locale.ROOT))
                ? null : new Struct().set("GroupId", group.id)
                .set("ProtocolType", group.protocolType() == null ? "" : group.protocolType())
                .set("GroupState", group.state().toString()).set("GroupType", CLASSIC))
                .stream().sorted(Comparator.comparing(group -> group.string("GroupId"))).toList();
    }

    /** 이름순 */
    public List<GroupInfo> groups() {
        return each(Group::info).stream().sorted(Comparator.comparing(GroupInfo::id)).toList();
    }

    /** @param view null 을 돌려주면 제외 */
    private <T> List<T> each(Function<Group, T> view) {
        List<T> results = new ArrayList<>();
        Arrays.stream(shards).filter(shard -> shard != null).forEach(shard -> {
            synchronized (shard) {
                shard.groups().forEach(group -> {
                    T result = view.apply(group);
                    if (result != null) {
                        results.add(result);
                    }
                });
            }
        });
        return results;
    }
}
