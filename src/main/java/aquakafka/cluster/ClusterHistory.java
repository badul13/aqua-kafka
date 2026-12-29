package aquakafka.cluster;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 브로커가 켜지고 꺼진 일과 그때 옮겨 간 리더 - 화면용, 최근 것만
 * 확정된 메타데이터 기록에서 읽음 - 어느 브로커에서 봐도 같고, 껐다 켜도 그대로
 */
public final class ClusterHistory {

    private static final int CAPACITY = 50;
    /** 리더마다 따로 저장한 같은 변경을 한 건으로 묶는 간격 */
    private static final long TOGETHER_MILLIS = 3000;

    public enum Kind {
        /** 새 컨트롤러 */
        CONTROLLER,
        /** 켜짐 */
        JOINED,
        /** 끄기 전에 맡은 것을 넘기는 중 */
        LEAVING,
        /** 다 넘기고 꺼짐 */
        LEFT,
        /** 말없이 꺼졌거나 소식이 끊김 */
        LOST,
        /** 맡던 브로커가 빠져 다른 사본이 이어받음 */
        LEADER,
        /** 배치할 때 정한 리더로 되돌림 */
        RETURNED,
        /** 켜져 있지만 리더를 못 따라가 isr 에서 빠짐 */
        BEHIND,
        /** isr 에 합류 */
        CAUGHT_UP
    }

    /**
     * 어느 브로커에 일어난 어떤 일
     *
     * @param broker 새 컨트롤러나 새 리더, 나머지는 바뀐 브로커 - 맡을 브로커가 없으면 비어 있음
     * @param from   앞의 컨트롤러나 리더 - 없었거나 나머지 일이면 비어 있음
     */
    public record What(Kind kind, Optional<Integer> broker, Optional<Integer> from) {

        private static What of(Kind kind, int broker) {
            return new What(kind, Optional.of(broker), Optional.empty());
        }

        private static What handed(Kind kind, int from, int to) {
            return new What(kind, known(to), known(from));
        }

        private static Optional<Integer> known(int leader) {
            return leader == ClusterImage.NO_LEADER ? Optional.empty() : Optional.of(leader);
        }
    }

    /** @param partitions 해당하는 파티션 - 토픽 이름순, 브로커만의 일이면 비어 있음 */
    public record Change(long at, What what, SortedMap<String, SortedSet<Integer>> partitions) {

        private Change(long at, What what) {
            this(at, what, new TreeMap<>());
        }

        private Change(long at, What what, String topic, int partition) {
            this(at, what, new TreeMap<>(Map.of(topic, new TreeSet<>(Set.of(partition)))));
        }

        /** 같은 일을 한 건으로 - 시각은 앞의 것 */
        private Change with(Change next) {
            SortedMap<String, SortedSet<Integer>> all = new TreeMap<>(partitions);
            next.partitions.forEach((topic, more) -> all.merge(topic, more, Change::union));
            return new Change(at, what, all);
        }

        private static SortedSet<Integer> union(SortedSet<Integer> some, SortedSet<Integer> more) {
            SortedSet<Integer> all = new TreeSet<>(some);
            all.addAll(more);
            return all;
        }
    }

    private final List<Change> recent = new ArrayList<>();
    private int controller = ClusterImage.NO_LEADER;

    /** 오래된 것부터 */
    synchronized List<Change> recent() {
        return List.copyOf(recent);
    }

    synchronized void elected(long at, int leader) {
        add(new Change(at, What.handed(Kind.CONTROLLER, controller, leader)));
        controller = leader;
    }

    /** 한꺼번에 저장된 기록을 반영하기 앞과 뒤 - 브로커의 일 먼저, 그래서 바뀐 파티션은 뒤에 */
    synchronized void committed(long at, ClusterImage before, ClusterImage after) {
        for (ClusterImage.Member now : after.members()) {
            turned(before, now).ifPresent(kind -> add(new Change(at, What.of(kind, now.id()))));
        }
        after.topics().stream()
                .flatMap(now -> before.topic(now.id()).stream().flatMap(was -> moved(at, was, now, after)))
                .collect(Collectors.toMap(Change::what, Function.identity(), Change::with, LinkedHashMap::new))
                .values().forEach(this::add);
    }

    /** 브로커가 켜지거나 꺼졌으면 그 일 */
    private static Optional<Kind> turned(ClusterImage before, ClusterImage.Member now) {
        boolean wasOn = before.alive(now.id());
        boolean wasLeaving = before.member(now.id()).filter(ClusterImage.Member::leaving).isPresent();
        if (wasOn && !now.alive()) {
            return Optional.of(wasLeaving ? Kind.LEFT : Kind.LOST);
        }
        if (!wasOn && now.alive()) {
            return Optional.of(Kind.JOINED);
        }
        return !wasLeaving && now.leaving() ? Optional.of(Kind.LEAVING) : Optional.empty();
    }

    /** 토픽 하나에서 달라진 것 - 파티션마다 따로, 새로 늘린 파티션은 생략 */
    private static Stream<Change> moved(long at, ClusterImage.TopicInfo was, ClusterImage.TopicInfo now,
                                        ClusterImage after) {
        // 안 바뀐 토픽은 같은 객체
        return was == now ? Stream.empty() : was.partitions().stream().flatMap(before ->
                moved(before, now.partitions().get(before.index()), after).stream()
                        .map(what -> new Change(at, what, now.name(), before.index())));
    }

    /** 파티션 하나에서 달라진 것 - 브로커가 빠져서 isr 도 준 것은 생략 */
    private static List<What> moved(ClusterImage.Partition was, ClusterImage.Partition now, ClusterImage after) {
        List<What> moved = new ArrayList<>();
        if (was.leader() != now.leader()) {
            boolean returned = after.active(was.leader()) && now.leader() == now.replicas().getFirst();
            moved.add(What.handed(returned ? Kind.RETURNED : Kind.LEADER, was.leader(), now.leader()));
        }
        was.isr().stream().filter(broker -> !now.isr().contains(broker) && after.active(broker))
                .forEach(broker -> moved.add(What.of(Kind.BEHIND, broker)));
        now.isr().stream().filter(broker -> !was.isr().contains(broker))
                .forEach(broker -> moved.add(What.of(Kind.CAUGHT_UP, broker)));
        return moved;
    }

    /** 방금 있던 같은 일에 합침 - 그 사이에 이 브로커에 다른 일이 있었으면 새 줄로 */
    private void add(Change change) {
        for (int i = recent.size() - 1; i >= 0 && change.at - recent.get(i).at < TOGETHER_MILLIS; i--) {
            Change earlier = recent.get(i);
            if (earlier.what.equals(change.what) && !earlier.partitions.isEmpty()) {
                recent.set(i, earlier.with(change));
                return;
            }
            if (earlier.what.broker.equals(change.what.broker)) {
                break;
            }
        }
        if (recent.size() == CAPACITY) {
            recent.removeFirst();
        }
        recent.add(change);
    }
}
