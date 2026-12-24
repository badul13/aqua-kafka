package aquakafka.group;

import aquakafka.protocol.ConsumerProtocol;
import aquakafka.protocol.Struct;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

/** 그룹 하나 - 멤버와 단계, 커밋한 오프셋 (ClassicGroup) */
final class Group {

    final String id;
    private GroupState state = GroupState.EMPTY;
    private GroupState previousState;
    /** 지금 단계가 된 시각 - 모르면 -1 */
    private long stateSince;
    /** 그룹의 종류, 소비자는 "consumer" - 멤버가 온 적 없으면 null */
    private String protocolType;
    /** 이번 세대가 파티션을 나누는 방식 - 멤버가 없으면 null */
    private String protocol;
    /** 파티션을 다시 나눌 때마다 1 증가 */
    private int generation;
    /** 파티션을 나누는 멤버 - 없으면 null */
    private String leader;
    /** 참가한 순서 */
    private final Map<String, Member> members = new LinkedHashMap<>();
    /** 번호만 받고 아직 참가하지 않은 클라이언트 */
    private final Set<String> pendingJoin = new HashSet<>();
    /** 이번 세대에 맡은 파티션을 아직 묻지 않은 멤버 */
    private final Set<String> pendingSync = new HashSet<>();
    /** 멤버들이 구독하는 토픽 - 모르면 없음 */
    private Optional<Set<String>> subscribed = Optional.empty();
    /** 첫 참가를 모으는 사이에 멤버가 더 왔는지 - 기다리는 시간을 늘릴 이유 */
    boolean grown;
    /** 마지막으로 다시 나누게 된 이유와 그 멤버의 번호 - 없으면 null */
    private Cause cause;
    private String causedBy;
    /** 다른 멤버를 기다리는 마감 시각 */
    long waitUntil;
    /** 토픽 → 파티션 → 오프셋 */
    private final Map<String, Map<Integer, CommittedOffset>> offsets = new TreeMap<>();

    Group(String id, long now) {
        this.id = id;
        stateSince = now;
    }

    /** 저장된 기록에서 - 멤버가 있으면 파티션까지 나눠 가진 상태 */
    void restore(String protocolType, String protocol, int generation, String leader, long stateSince,
                 List<Member> restored) {
        this.protocolType = protocolType;
        this.protocol = protocol;
        this.generation = generation;
        this.leader = leader;
        this.stateSince = stateSince;
        members.clear();
        restored.forEach(member -> members.put(member.id, member));
        state = members.isEmpty() ? GroupState.EMPTY : GroupState.STABLE;
        previousState = null;
        subscribed = findSubscribed();
    }

    GroupState state() {
        return state;
    }

    boolean in(GroupState... states) {
        return List.of(states).contains(state);
    }

    void moveTo(GroupState next, long now) {
        previousState = state;
        state = next;
        stateSince = now;
    }

    /** @param member 한 명이 아니면 null */
    void causedBy(Cause cause, Member member) {
        this.cause = cause;
        causedBy = member == null ? null : member.id;
    }

    /** 빈 그룹의 첫 참가를 모으는 중 - 모두 모인 것 같아도 정한 시간은 기다림 */
    boolean gathering() {
        return state == GroupState.PREPARING_REBALANCE && previousState == GroupState.EMPTY;
    }

    long stateSince() {
        return stateSince;
    }

    String protocolType() {
        return protocolType;
    }

    String protocol() {
        return protocol;
    }

    int generation() {
        return generation;
    }

    String leader() {
        return leader;
    }

    boolean leads(Member member) {
        return member.id.equals(leader);
    }

    Collection<Member> members() {
        return members.values();
    }

    Optional<Member> member(String memberId) {
        return Optional.ofNullable(members.get(memberId));
    }

    /** 껐다 켠 멤버의 자리 */
    Optional<Member> memberByInstance(String instanceId) {
        return members.values().stream().filter(member -> instanceId.equals(member.instanceId)).findFirst();
    }

    void add(Member member, String type, CompletableFuture<Struct> response) {
        if (members.isEmpty()) {
            protocolType = type;
        }
        if (leader == null) {
            leader = member.id;
        }
        members.put(member.id, member);
        member.awaitJoin(response);
        pendingJoin.remove(member.id);
    }

    /** 번호만 받은 클라이언트도 같은 방법으로 */
    void remove(String memberId) {
        members.remove(memberId);
        pendingJoin.remove(memberId);
        pendingSync.remove(memberId);
        if (memberId.equals(leader)) {
            leader = members.isEmpty() ? null : members.keySet().iterator().next();
        }
    }

    /** 같은 자리의 멤버에게 새 번호 - 맡은 파티션과 리더 자리도 그대로 넘김 */
    Member rename(Member member, String newId) {
        Member renamed = member.renamed(newId);
        members.remove(member.id);
        members.put(newId, renamed);
        if (member.id.equals(leader)) {
            leader = newId;
        }
        return renamed;
    }

    Set<String> pendingJoin() {
        return pendingJoin;
    }

    Set<String> pendingSync() {
        return pendingSync;
    }

    long joining() {
        return members.values().stream().filter(Member::joining).count();
    }

    boolean allJoined() {
        return pendingJoin.isEmpty() && members.values().stream().allMatch(Member::joining);
    }

    /** 다시 참가하지 않은 리더 대신 다른 멤버로 - 참가한 멤버가 없으면 false */
    boolean electLeader() {
        if (leader == null) {
            return false;
        }
        if (members.get(leader).joining()) {
            return true;
        }
        Optional<Member> next = members.values().stream().filter(Member::joining).findFirst();
        next.ifPresent(member -> leader = member.id);
        return next.isPresent();
    }

    /** 가장 오래 걸리는 멤버에 맞춤 */
    int rebalanceTimeout() {
        return members.values().stream().mapToInt(Member::rebalanceTimeout).max().orElse(0);
    }

    /** 모든 멤버가 쓸 수 있는 방식이 하나는 남아야 참가 가능 */
    boolean accepts(String type, List<Member.Protocol> protocols) {
        if (state == GroupState.EMPTY) {
            return !type.isEmpty() && !protocols.isEmpty();
        }
        return type.equals(protocolType) && protocols.stream()
                .anyMatch(one -> members.values().stream().allMatch(member -> member.supports(one.name())));
    }

    /** 다수결 - 멤버마다 모두가 쓸 수 있는 방식 중 자기 목록의 첫 번째에 한 표 */
    String vote() {
        Map<String, Integer> votes = new HashMap<>();
        for (Member member : members.values()) {
            String choice = member.protocols().stream().map(Member.Protocol::name)
                    .filter(name -> members.values().stream().allMatch(other -> other.supports(name)))
                    .findFirst().orElseThrow();
            votes.merge(choice, 1, Integer::sum);
        }
        return votes.entrySet().stream().max(Comparator.comparingInt(Map.Entry::getValue)).orElseThrow().getKey();
    }

    /** 다음 세대로 - 멤버가 없으면 빈 그룹 */
    void nextGeneration(long now) {
        generation++;
        protocol = members.isEmpty() ? null : vote();
        subscribed = findSubscribed();
        moveTo(members.isEmpty() ? GroupState.EMPTY : GroupState.COMPLETING_REBALANCE, now);
        pendingSync.clear();
    }

    private Optional<Set<String>> findSubscribed() {
        if (!consumes()) {
            return Optional.empty();
        }
        Set<String> topics = new HashSet<>();
        for (Member member : members.values()) {
            Optional<List<String>> names = ConsumerProtocol.topics(member.metadata(protocol));
            if (names.isEmpty()) {
                return Optional.empty();
            }
            topics.addAll(names.get());
        }
        return Optional.of(topics);
    }

    boolean consumes() {
        return ConsumerProtocol.TYPE.equals(protocolType);
    }

    /** 모르면 소비자 그룹은 구독한다고 봄 - 읽고 있을 수 있는 토픽의 오프셋을 지우지 않게 */
    boolean subscribes(String topic) {
        return subscribed.map(topics -> topics.contains(topic)).orElseGet(this::consumes);
    }

    boolean knowsSubscribed() {
        return subscribed.isPresent();
    }

    Map<String, Map<Integer, CommittedOffset>> offsets() {
        return offsets;
    }

    /** 커밋한 적이 있을 때만 */
    Optional<CommittedOffset> offset(String topic, int partition) {
        return Optional.ofNullable(offsets.getOrDefault(topic, Map.of()).get(partition));
    }

    void commit(String topic, int partition, CommittedOffset offset) {
        offsets.computeIfAbsent(topic, name -> new TreeMap<>()).put(partition, offset);
    }

    void forget(String topic, int partition) {
        offsets.computeIfPresent(topic, (name, partitions) -> {
            partitions.remove(partition);
            return partitions.isEmpty() ? null : partitions;
        });
    }

    GroupInfo info() {
        boolean gathering = in(GroupState.PREPARING_REBALANCE);
        List<GroupInfo.MemberInfo> people = members.values().stream()
                .map(member -> new GroupInfo.MemberInfo(member.id, member.instanceId, member.clientId,
                        member.clientHost, gathering ? member.joining() : !pendingSync.contains(member.id),
                        member.sessionTimeout(), member.waiting() ? -1 : member.expiresAt, member.assignment))
                .toList();
        List<GroupInfo.Committed> committed = new ArrayList<>();
        offsets.forEach((topic, partitions) -> partitions.forEach((partition, offset) ->
                committed.add(new GroupInfo.Committed(topic, partition, offset.offset()))));
        return new GroupInfo(id, state.toString(), protocol == null ? "" : protocol, generation,
                leader == null ? "" : leader, cause, causedBy,
                in(GroupState.PREPARING_REBALANCE, GroupState.COMPLETING_REBALANCE) ? waitUntil : -1, people,
                committed);
    }
}
