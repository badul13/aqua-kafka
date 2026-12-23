package aquakafka.raft;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** 리더가 아는 나머지 투표자의 사정 - Quorum 의 락 안에서만, 시간은 나노초 */
final class Followers {

    private static final class Follower {
        /** 여기 앞까지는 디스크에 있음 - 아직 읽어 간 적이 없으면 -1 */
        private long endOffset = -1;
        private long fetchedAt = System.nanoTime();
        /** 리더라고 알린 시각 - 아직이면 0 */
        private long greetedAt;
    }

    private final Map<Integer, Follower> all = new TreeMap<>();

    /** 새 임기 - 앞의 임기에 알던 것은 버림 */
    void reset(Set<Integer> ids) {
        all.clear();
        ids.forEach(id -> all.put(id, new Follower()));
    }

    /** @return 전보다 더 가져갔으면 true */
    boolean fetched(int id, long offset) {
        Follower follower = all.get(id);
        if (follower == null) {
            return false;
        }
        follower.fetchedAt = System.nanoTime();
        if (offset <= follower.endOffset) {
            return false;
        }
        follower.endOffset = offset;
        return true;
    }

    /** @param own 리더 자신의 끝 */
    long majority(long own) {
        List<Long> ends = new ArrayList<>(List.of(own));
        all.values().forEach(follower -> ends.add(follower.endOffset));
        ends.sort(Comparator.reverseOrder());
        return ends.get(ends.size() / 2);
    }

    /** limit 안에 읽어 간 투표자의 수 */
    long reachable(long limit) {
        long now = System.nanoTime();
        return all.values().stream().filter(follower -> now - follower.fetchedAt < limit).count();
    }

    /** 새 리더를 아직 모르는 듯한 투표자 - 한 번 고르면 limit 동안은 다시 고르지 않음 */
    List<Integer> toGreet(long limit) {
        long now = System.nanoTime();
        List<Integer> found = new ArrayList<>();
        all.forEach((id, follower) -> {
            boolean silent = follower.endOffset < 0 || now - follower.fetchedAt > limit;
            if (silent && (follower.greetedAt == 0 || now - follower.greetedAt > limit)) {
                follower.greetedAt = now;
                found.add(id);
            }
        });
        return found;
    }

    /** 많이 따라온 순서 */
    List<Integer> byProgress() {
        return all.entrySet().stream()
                .sorted(Comparator.comparingLong(entry -> -entry.getValue().endOffset))
                .map(Map.Entry::getKey).toList();
    }
}
