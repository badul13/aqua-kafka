package aquakafka.group;

import static aquakafka.protocol.FieldNames.*;
import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * 멤버의 참가·배정·하트비트·탈퇴 (GroupMetadataManager 의 classic 그룹)
 * 멤버가 바뀌면 모두 다시 참가시켜(JoinGroup) 리더를 정하고, 리더가 나눈 파티션을 각자에게 전달(SyncGroup)
 */
final class Membership {

    /** 응답을 못 받은 새 멤버를 없애기까지 - 이미 접속을 끊었어도 알 길이 없음 */
    private static final int NEW_MEMBER_TIMEOUT = 5 * 60 * 1000;
    /** 번호부터 받고 다시 참가하는 첫 버전 */
    private static final int MEMBER_ID_VERSION = 4;
    /** 배정을 건너뛰라고 리더에게 알릴 수 있는 첫 버전 */
    private static final int SKIP_ASSIGNMENT_VERSION = 9;
    private static final String NO_MEMBER = "";

    /**
     * 참가 요청의 내용
     *
     * @param memberId   처음이면 빈 문자열
     * @param instanceId 고정 멤버가 아니면 null
     */
    private record Joining(int version, String clientId, String clientHost, String memberId, String instanceId,
                           String type, List<Member.Protocol> protocols, int rebalanceTimeout, int sessionTimeout) {

        static Joining of(int version, String clientId, String clientHost, Struct request) {
            List<Member.Protocol> protocols = request.structs(PROTOCOLS).stream()
                    .map(one -> new Member.Protocol(one.string(NAME), one.bytes(PROTOCOL_METADATA))).toList();
            int session = request.int32(SESSION_TIMEOUT_MS);
            return new Joining(version, clientId, clientHost, request.string(MEMBER_ID),
                    request.string(GROUP_INSTANCE_ID), request.string(PROTOCOL_TYPE), protocols,
                    version == 0 ? session : request.int32(REBALANCE_TIMEOUT_MS), session);
        }

        boolean first() {
            return memberId.equals(NO_MEMBER);
        }

        boolean fixed() {
            return instanceId != null;
        }

        String newId() {
            return (fixed() ? instanceId : clientId) + "-" + UUID.randomUUID();
        }

        Member member(String id) {
            return new Member(id, instanceId, clientId, clientHost, protocols, rebalanceTimeout, sessionTimeout);
        }
    }

    private final GroupShard shard;

    Membership(GroupShard shard) {
        this.shard = shard;
    }

    /** @return 다른 멤버가 모일 때까지 나중에 끝날 수 있음 */
    CompletableFuture<Struct> join(int version, String clientId, String clientHost, Struct request) {
        Joining joining = Joining.of(version, clientId, clientHost, request);
        String groupId = request.string(GROUP_ID);
        if (shard.find(groupId).isEmpty()) {
            ErrorCode problem = joining.first() ? create(groupId) : ErrorCode.UNKNOWN_MEMBER_ID;
            if (problem != ErrorCode.NONE) {
                return refuse(joining.memberId, problem);
            }
        }
        Group group = shard.findOrCreate(groupId);
        if (!hasRoom(group, joining.memberId)) {
            group.remove(joining.memberId);
            return refuse(NO_MEMBER, ErrorCode.GROUP_MAX_SIZE_REACHED);
        }
        if (!group.accepts(joining.type, joining.protocols)) {
            return refuse(joining.memberId, ErrorCode.INCONSISTENT_GROUP_PROTOCOL);
        }
        return joining.first() ? enter(group, joining) : comeBack(group, joining);
    }

    private ErrorCode create(String groupId) {
        Group group = shard.findOrCreate(groupId);
        ErrorCode saved = save(group, Map.of());
        if (saved != ErrorCode.NONE) {
            shard.remove(group);
        }
        return saved;
    }

    private static Struct refusal(String memberId, ErrorCode error) {
        return new Struct().error(error).set(PROTOCOL_NAME, null).set(MEMBER_ID, memberId);
    }

    private static CompletableFuture<Struct> refuse(String memberId, ErrorCode error) {
        return completedFuture(refusal(memberId, error));
    }

    private boolean hasRoom(Group group, String memberId) {
        Optional<Member> member = group.member(memberId);
        int maxSize = shard.config.maxSize();
        return switch (group.state()) {
            case EMPTY -> true;
            // 다시 참가한 수로 셈 - 최대 멤버 수를 줄였을 때 늦게 온 멤버부터 빠지게
            case PREPARING_REBALANCE -> member.filter(Member::joining).isPresent() || group.joining() < maxSize;
            case COMPLETING_REBALANCE, STABLE -> member.isPresent() || group.members().size() < maxSize;
        };
    }

    /** 번호 없이 온 클라이언트 */
    private CompletableFuture<Struct> enter(Group group, Joining joining) {
        String id = joining.newId();
        if (joining.fixed()) {
            return group.memberByInstance(joining.instanceId).map(old -> takeOver(group, old, id, joining))
                    .orElseGet(() -> add(group, id, joining));
        }
        if (joining.version < MEMBER_ID_VERSION) {
            return add(group, id, joining);
        }
        // 번호만 주고 그 번호로 다시 참가하게 - 응답을 못 받고 재시도한 클라이언트가 멤버로 쌓이지 않음 (KIP-394)
        group.pendingJoin().add(id);
        awaitHeartbeat(group, id, joining.sessionTimeout);
        return refuse(id, ErrorCode.MEMBER_ID_REQUIRED);
    }

    private CompletableFuture<Struct> add(Group group, String id, Joining joining) {
        CompletableFuture<Struct> response = new CompletableFuture<>();
        Member member = joining.member(id);
        member.fresh = true;
        group.grown |= group.gathering();
        group.add(member, joining.type, response);
        awaitHeartbeat(group, id, NEW_MEMBER_TIMEOUT);
        rebalance(group, Cause.JOINED, member);
        return response;
    }

    /** 번호가 있는 클라이언트 - 방금 번호를 받았거나 이미 멤버 */
    private CompletableFuture<Struct> comeBack(Group group, Joining joining) {
        String id = joining.memberId;
        if (group.pendingJoin().contains(id)) {
            // 고정 멤버는 번호만 받는 단계가 없음
            return joining.fixed() ? refuse(NO_MEMBER, ErrorCode.UNKNOWN_SERVER_ERROR) : add(group, id, joining);
        }
        ErrorCode problem = check(group, id, joining.instanceId);
        if (problem != ErrorCode.NONE) {
            return refuse(id, problem);
        }
        Member member = group.member(id).orElseThrow();
        boolean changed = !member.protocols().equals(joining.protocols);
        return switch (group.state()) {
            case EMPTY -> refuse(id, ErrorCode.UNKNOWN_MEMBER_ID);
            case PREPARING_REBALANCE -> rejoin(group, member, joining, Cause.REJOINED);
            // 응답을 못 받고 다시 보낸 참가 - 이번 세대의 내용을 한 번 더
            case COMPLETING_REBALANCE -> changed ? rejoin(group, member, joining, Cause.REJOINED)
                    : completedFuture(joined(group, member, group.leads(member)));
            // 리더의 재참가는 파티션 수처럼 멤버 정보에 없는 것이 바뀌었다는 뜻
            case STABLE -> changed || group.leads(member) ? rejoin(group, member, joining, Cause.REJOINED)
                    : completedFuture(joined(group, member, false));
        };
    }

    private CompletableFuture<Struct> rejoin(Group group, Member member, Joining joining, Cause cause) {
        CompletableFuture<Struct> response = new CompletableFuture<>();
        member.update(joining.protocols, joining.rebalanceTimeout, joining.sessionTimeout);
        member.awaitJoin(response);
        rebalance(group, cause, member);
        return response;
    }

    /** 껐다 켠 고정 멤버 - 새 번호로 있던 자리를 이어받음, 나누는 방식이 그대로면 다시 나누지 않음 (KIP-345) */
    private CompletableFuture<Struct> takeOver(Group group, Member old, String newId, Joining joining) {
        String oldLeader = group.leader();
        old.answerJoin(refusal(old.id, ErrorCode.FENCED_INSTANCE_ID));
        old.answerSync(new Struct().error(ErrorCode.FENCED_INSTANCE_ID));
        Member member = group.rename(old, newId);
        awaitHeartbeat(group, member);
        member.update(joining.protocols, joining.rebalanceTimeout, joining.sessionTimeout);
        if (!group.in(GroupState.STABLE) || !group.vote().equals(group.protocol())) {
            return rejoin(group, member, joining, Cause.JOINED);
        }
        ErrorCode saved = save(group, assignments(group));
        if (saved != ErrorCode.NONE) {
            Member restored = group.rename(member, old.id);
            restored.update(old.protocols(), old.rebalanceTimeout(), old.sessionTimeout());
            awaitHeartbeat(group, restored);
            return completedFuture(joined(group, restored, false).error(saved).set(MEMBER_ID, NO_MEMBER));
        }
        if (joining.version < SKIP_ASSIGNMENT_VERSION) {
            // 배정을 건너뛰라고 할 수 없는 버전 - 옛 번호를 리더로 알려 다시 나누지 않게
            return afterCommit(joined(group, member, false).set(LEADER_MEMBER, oldLeader));
        }
        boolean leads = group.leads(member);
        return afterCommit(joined(group, member, leads).set(SKIP_ASSIGNMENT, leads));
    }

    private CompletableFuture<Struct> afterCommit(Struct joined) {
        return shard.afterCommit(joined, error -> refusal(NO_MEMBER, error));
    }

    /** @param withMembers 파티션을 나눌 리더에게만 */
    private static Struct joined(Group group, Member member, boolean withMembers) {
        List<Struct> members = !withMembers ? List.of() : group.members().stream()
                .map(one -> new Struct().set(MEMBER_ID, one.id).set(GROUP_INSTANCE_ID, one.instanceId)
                        .set(PROTOCOL_METADATA, one.metadata(group.protocol()))).toList();
        return new Struct().error(ErrorCode.NONE)
                .set(GENERATION_ID, group.generation())
                .set(PROTOCOL_TYPE, group.protocolType())
                .set(PROTOCOL_NAME, group.protocol())
                .set(LEADER_MEMBER, group.leader())
                .set(MEMBER_ID, member.id)
                .set(MEMBERS, members);
    }

    /** 이 그룹의 멤버가 맞는지 */
    static ErrorCode check(Group group, String memberId, String instanceId) {
        if (instanceId != null) {
            return group.memberByInstance(instanceId).map(current ->
                            current.id.equals(memberId) ? ErrorCode.NONE : ErrorCode.FENCED_INSTANCE_ID)
                    .orElse(ErrorCode.UNKNOWN_MEMBER_ID);
        }
        return group.member(memberId).isPresent() ? ErrorCode.NONE : ErrorCode.UNKNOWN_MEMBER_ID;
    }

    /** 멤버가 바뀌었을 때마다 - 이미 모으는 중이면 다 모였는지만 확인 */
    private void rebalance(Group group, Cause cause, Member member) {
        if (!group.in(GroupState.PREPARING_REBALANCE)) {
            prepare(group, cause, member);
        } else if (!group.gathering() && group.allJoined()) {
            finishJoin(group);
        }
    }

    /** @param member 이유가 된 멤버 - 한 명이 아니면 null */
    private void prepare(Group group, Cause cause, Member member) {
        if (group.in(GroupState.COMPLETING_REBALANCE)) {
            group.members().forEach(one -> one.assignment = Member.NOTHING);
            answerSyncs(group, ErrorCode.REBALANCE_IN_PROGRESS);
        }
        group.pendingSync().clear();
        shard.timers.cancel(syncKey(group));
        boolean first = group.in(GroupState.EMPTY);
        group.moveTo(GroupState.PREPARING_REBALANCE, System.currentTimeMillis());
        group.causedBy(cause, member);
        if (first) {
            int delay = shard.config.initialDelay();
            gather(group, delay, Math.max(group.rebalanceTimeout() - delay, 0));
        } else if (group.allJoined()) {
            finishJoin(group);
        } else {
            awaitJoins(group);
        }
    }

    /**
     * 빈 그룹의 첫 멤버들을 함께 시작하게 - 한 명씩 올 때마다 다시 나누지 않음 (KIP-134)
     *
     * @param left 멤버가 계속 늘면 더 기다릴 수 있는 시간
     */
    private void gather(Group group, int delay, int left) {
        await(joinKey(group), group, delay, () -> {
            if (group.grown && left > 0) {
                group.grown = false;
                gather(group, Math.min(shard.config.initialDelay(), left), Math.max(left - delay, 0));
            } else {
                finishJoin(group);
            }
        });
    }

    private void awaitJoins(Group group) {
        await(joinKey(group), group, group.rebalanceTimeout(), () -> finishJoin(group));
    }

    private void await(Timers.Key key, Group group, int millis, Runnable work) {
        group.waitUntil = System.currentTimeMillis() + millis;
        shard.timers.start(key, millis, work);
    }

    /** 다 모였거나 시간이 다 됨 - 다시 참가한 멤버로 다음 세대 시작 */
    private void finishJoin(Group group) {
        shard.timers.cancel(joinKey(group));
        for (Member member : List.copyOf(group.members())) {
            // 고정 멤버는 껐다 켜는 중일 수 있음 - 세션이 끝날 때까지 자리 유지
            if (!member.joining() && member.instanceId == null) {
                drop(group, member.id);
            }
        }
        if (!group.electLeader() && !group.members().isEmpty()) {
            awaitJoins(group);
            return;
        }
        group.nextGeneration(System.currentTimeMillis());
        if (group.in(GroupState.EMPTY)) {
            // 저장 못 해도 진행 - 재시작하면 나간 멤버가 되살아나지만 세션이 끝나 다시 비워짐
            save(group, Map.of());
            return;
        }
        for (Member member : group.members()) {
            member.answerJoin(joined(group, member, group.leads(member)));
            awaitHeartbeat(group, member);
            member.fresh = false;
            group.pendingSync().add(member.id);
        }
        int generation = group.generation();
        await(syncKey(group), group, group.rebalanceTimeout(), () -> expireSync(group, generation));
    }

    private void expireSync(Group group, int generation) {
        if (generation == group.generation() && !group.pendingSync().isEmpty()
                && group.in(GroupState.COMPLETING_REBALANCE, GroupState.STABLE)) {
            List.copyOf(group.pendingSync()).forEach(memberId -> drop(group, memberId));
            prepare(group, Cause.UNSYNCED, null);
        }
    }

    /** @return 리더의 배정을 기다리느라 나중에 끝날 수 있음 */
    CompletableFuture<Struct> sync(Struct request) {
        Optional<Group> found = shard.find(request.string(GROUP_ID));
        ErrorCode problem = found.map(group -> checkSync(group, request)).orElse(ErrorCode.UNKNOWN_MEMBER_ID);
        if (problem != ErrorCode.NONE) {
            return completedFuture(new Struct().error(problem));
        }
        Group group = found.orElseThrow();
        Member member = group.member(request.string(MEMBER_ID)).orElseThrow();
        group.pendingSync().remove(member.id);
        if (group.pendingSync().isEmpty()) {
            shard.timers.cancel(syncKey(group));
        }
        if (group.in(GroupState.STABLE)) {
            return completedFuture(assigned(group, member));
        }
        CompletableFuture<Struct> response = new CompletableFuture<>();
        member.awaitSync(response);
        if (group.leads(member)) {
            Map<String, ByteBuffer> assignments = new HashMap<>();
            request.structs(ASSIGNMENTS)
                    .forEach(one -> assignments.put(one.string(MEMBER_ID), one.bytes(ASSIGNMENT)));
            assign(group, assignments);
        }
        return response;
    }

    private static ErrorCode checkSync(Group group, Struct request) {
        ErrorCode problem = check(group, request.string(MEMBER_ID), request.string(GROUP_INSTANCE_ID));
        if (problem != ErrorCode.NONE) {
            return problem;
        }
        if (request.int32(GENERATION_ID) != group.generation()) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        if (differs(request.string(PROTOCOL_TYPE), group.protocolType())
                || differs(request.string(PROTOCOL_NAME), group.protocol())) {
            return ErrorCode.INCONSISTENT_GROUP_PROTOCOL;
        }
        return group.in(GroupState.PREPARING_REBALANCE) ? ErrorCode.REBALANCE_IN_PROGRESS : ErrorCode.NONE;
    }

    /** @param sent 옛 버전은 보내지 않아 null */
    private static boolean differs(String sent, String current) {
        return sent != null && !sent.equals(current);
    }

    private void assign(Group group, Map<String, ByteBuffer> assignments) {
        ErrorCode saved = save(group, assignments);
        if (saved != ErrorCode.NONE) {
            startOver(group, saved);
            return;
        }
        int generation = group.generation();
        shard.whenCommitted(error -> {
            if (!group.in(GroupState.COMPLETING_REBALANCE) || generation != group.generation()) {
                // 기다리는 사이에 다시 나누기 시작함 - 이 배정은 옛것
                return;
            }
            if (error != ErrorCode.NONE) {
                startOver(group, error);
                return;
            }
            group.members().forEach(member ->
                    member.assignment = assignments.getOrDefault(member.id, Member.NOTHING));
            group.moveTo(GroupState.STABLE, System.currentTimeMillis());
            answerSyncs(group, ErrorCode.NONE);
        });
    }

    /** 배정을 저장하지 못함 */
    private void startOver(Group group, ErrorCode error) {
        answerSyncs(group, error);
        prepare(group, Cause.UNSAVED, null);
    }

    private void answerSyncs(Group group, ErrorCode error) {
        for (Member member : group.members()) {
            if (member.answerSync(error == ErrorCode.NONE ? assigned(group, member) : new Struct().error(error))) {
                // 응답을 기다리는 동안 끝난 세션은 무시했으므로 여기서부터 다시
                awaitHeartbeat(group, member);
            }
        }
    }

    private static Struct assigned(Group group, Member member) {
        return new Struct().error(ErrorCode.NONE)
                .set(PROTOCOL_TYPE, group.protocolType())
                .set(PROTOCOL_NAME, group.protocol())
                .set(ASSIGNMENT, member.assignment);
    }

    ErrorCode heartbeat(Struct request) {
        return shard.find(request.string(GROUP_ID)).map(group -> heartbeat(group, request))
                .orElse(ErrorCode.UNKNOWN_MEMBER_ID);
    }

    private ErrorCode heartbeat(Group group, Struct request) {
        ErrorCode problem = check(group, request.string(MEMBER_ID), request.string(GROUP_INSTANCE_ID));
        if (problem != ErrorCode.NONE) {
            return problem;
        }
        if (request.int32(GENERATION_ID) != group.generation()) {
            return ErrorCode.ILLEGAL_GENERATION;
        }
        awaitHeartbeat(group, group.member(request.string(MEMBER_ID)).orElseThrow());
        // 멤버가 리밸런싱을 알게 되는 길 - 이 응답을 보고 다시 참가
        return group.in(GroupState.PREPARING_REBALANCE) ? ErrorCode.REBALANCE_IN_PROGRESS : ErrorCode.NONE;
    }

    void awaitHeartbeat(Group group, Member member) {
        member.expiresAt = System.currentTimeMillis() + member.sessionTimeout();
        awaitHeartbeat(group, member.id, member.sessionTimeout());
    }

    private void awaitHeartbeat(Group group, String memberId, int timeout) {
        shard.timers.start(heartbeatKey(group, memberId), timeout, () -> expireSession(group, memberId));
    }

    private void expireSession(Group group, String memberId) {
        Optional<Member> member = group.member(memberId).filter(found -> !found.excused());
        if (member.isPresent()) {
            remove(group, memberId);
            if (group.in(GroupState.PREPARING_REBALANCE)) {
                finishJoinIfReady(group);
            } else {
                prepare(group, Cause.EXPIRED, member.get());
            }
        } else if (group.pendingJoin().contains(memberId)) {
            // 번호만 받은 클라이언트 - 맡은 파티션이 없어 다시 나눌 일도 없음
            drop(group, memberId);
            finishJoinIfReady(group);
        }
    }

    /** 빠진 쪽이 마지막으로 기다리던 멤버였으면 - Kafka 와 같이 첫 참가를 모으는 중이어도 */
    private void finishJoinIfReady(Group group) {
        if (group.in(GroupState.PREPARING_REBALANCE) && group.allJoined()) {
            finishJoin(group);
        }
    }

    /** 재시작 뒤 - 저장된 멤버가 아직 살아 있는지 세션 시간만큼 기다림 */
    void resume(Group group) {
        group.members().forEach(member -> awaitHeartbeat(group, member));
        if (group.members().size() > shard.config.maxSize()) {
            prepare(group, Cause.OVERSIZED, null);
        }
    }

    /** 다른 브로커가 맡게 됨 - 기다리던 멤버가 새 담당을 찾아가게 (onUnloaded) */
    void abandon(Group group) {
        for (Member member : group.members()) {
            member.answerJoin(refusal(member.id, ErrorCode.NOT_COORDINATOR));
            member.answerSync(new Struct().error(ErrorCode.NOT_COORDINATOR));
        }
    }

    /** @return 멤버마다 결과 */
    List<Struct> leave(Struct request) {
        List<Struct> asked = request.structs(MEMBERS);
        return shard.find(request.string(GROUP_ID)).map(group -> leave(group, asked)).orElseGet(() ->
                asked.stream().map(one -> result(one, ErrorCode.UNKNOWN_MEMBER_ID)).toList());
    }

    private List<Struct> leave(Group group, List<Struct> asked) {
        List<Struct> results = new ArrayList<>();
        boolean changed = false;
        Member last = null;
        for (Struct one : asked) {
            String instanceId = one.string(GROUP_INSTANCE_ID);
            String memberId = target(group, one.string(MEMBER_ID), instanceId);
            ErrorCode problem = group.pendingJoin().contains(memberId) ? ErrorCode.NONE
                    : check(group, memberId, instanceId);
            if (problem == ErrorCode.NONE) {
                changed = true;
                last = group.member(memberId).orElse(last);
                remove(group, memberId);
            }
            results.add(result(one, problem));
        }
        if (changed && !group.in(GroupState.EMPTY)) {
            rebalance(group, Cause.LEFT, last);
        }
        return results;
    }

    private static Struct result(Struct asked, ErrorCode error) {
        return asked.only(MEMBER_ID, GROUP_INSTANCE_ID).error(error);
    }

    /** 관리 도구는 고정 멤버의 이름만 알고 번호는 모름 */
    private static String target(Group group, String memberId, String instanceId) {
        return memberId.equals(NO_MEMBER) && instanceId != null
                ? group.memberByInstance(instanceId).map(member -> member.id).orElse(memberId) : memberId;
    }

    /** 참가 응답을 기다리던 중이면 다시 시도하게 알리고 제거 */
    private void remove(Group group, String memberId) {
        group.member(memberId).ifPresent(member ->
                member.answerJoin(refusal(NO_MEMBER, ErrorCode.UNKNOWN_MEMBER_ID)));
        drop(group, memberId);
    }

    private void drop(Group group, String memberId) {
        group.remove(memberId);
        shard.timers.cancel(heartbeatKey(group, memberId));
    }

    private ErrorCode save(Group group, Map<String, ByteBuffer> assignments) {
        return shard.write(List.of(GroupRecords.group(group, assignments)));
    }

    private static Map<String, ByteBuffer> assignments(Group group) {
        Map<String, ByteBuffer> assignments = new HashMap<>();
        group.members().forEach(member -> assignments.put(member.id, member.assignment));
        return assignments;
    }

    private static Timers.Key heartbeatKey(Group group, String memberId) {
        return new Timers.Key(Timers.Kind.HEARTBEAT, group.id, memberId);
    }

    private static Timers.Key joinKey(Group group) {
        return new Timers.Key(Timers.Kind.JOIN, group.id, "");
    }

    private static Timers.Key syncKey(Group group) {
        return new Timers.Key(Timers.Kind.SYNC, group.id, "");
    }
}
