package aquakafka.storage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** 보관 기준을 넘긴 파일 - 고르기와 지우기 (UnifiedLog.deleteOldSegments) */
final class OldSegments {

    /** 지우기로 한 파일을 실제로 지울 때까지 - 읽던 요청이 끝날 시간 (file.delete.delay.ms) */
    private static final long DELETE_DELAY_MILLIS = 60_000;

    private final LogConfig config;
    private final Segments segments;
    private final ScheduledExecutorService background;
    /** 이름만 바꾸고 아직 안 지운 파일 */
    private final Set<Segment> retired = ConcurrentHashMap.newKeySet();

    OldSegments(LogConfig config, Segments segments, ScheduledExecutorService background) {
        this.config = config;
        this.segments = segments;
        this.background = background;
    }

    /** 전체 크기가 기준보다 큰 만큼 오래된 것부터 */
    List<Segment> oversized(long endOffset, long visible) {
        List<Segment> found = new ArrayList<>();
        if (config.retentionBytes() >= 0) {
            long left = segments.all().stream().mapToLong(Segment::size).sum();
            for (Segment segment : deletable(endOffset, visible)) {
                left -= segment.size();
                if (left < config.retentionBytes()) {
                    break;
                }
                found.add(segment);
            }
        }
        return found;
    }

    /** 마지막 메시지까지 보관 시간을 넘긴 것 */
    List<Segment> expired(long endOffset, long visible, long now) {
        if (config.retentionMillis() < 0) {
            return List.of();
        }
        return deletable(endOffset, visible).stream()
                .takeWhile(segment -> now - segment.largestTimestamp() > config.retentionMillis()).toList();
    }

    /** 메시지가 있고 모두 소비자에게 보이는 파일 - 비는 것은 새로 넘어간 마지막 파일뿐 */
    private List<Segment> deletable(long endOffset, long visible) {
        return segments.all().stream().filter(segment -> segment.size() > 0)
                .takeWhile(segment -> segments.endOf(segment).orElse(endOffset) <= visible).toList();
    }

    /** 다시 켜도 안 보이게 이름부터 바꾸고, 실제로는 나중에 지움 */
    void retire(Segment segment) throws IOException {
        segments.remove(segment);
        retired.add(segment);
        background.schedule(() -> destroy(segment), DELETE_DELAY_MILLIS, TimeUnit.MILLISECONDS);
        segment.retire();
    }

    /** 로그를 닫을 때 - 기다리지 않고 지금 */
    void destroyRetired() {
        List.copyOf(retired).forEach(this::destroy);
    }

    private void destroy(Segment segment) {
        if (retired.remove(segment)) {
            try {
                segment.destroy();
            } catch (IOException e) {
                System.err.printf("[aqua-kafka] 지운 파일 정리 실패 (다음 기동 때 다시 시도): %s%n", e);
            }
        }
    }
}
