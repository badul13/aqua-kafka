package aquakafka.observe;

import aquakafka.protocol.Api;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * 최근 사건 보관 - 화면을 늦게 열어도 방금 지나간 요청이 보이게
 * 넣는 쪽은 통신·처리 스레드, 읽는 쪽은 화면마다 하나
 */
public final class Recorder {

    static final int CAPACITY = 500;
    /** 보관할 바이트 상한 - 넘는 메시지는 앞부분만 */
    static final int MAX_BYTES = 16 * 1024;
    /** 요청마다 다른 번호의 뒤 */
    private static final int AFTER_CORRELATION_ID = 12;

    private final Deque<Event> recent = new ArrayDeque<>();
    private long nextSeq = 1;
    private long exchanges;

    public synchronized void opened(int connection, String remote) {
        add(new Event.Opened(nextSeq++, System.currentTimeMillis(), connection, remote));
    }

    public synchronized void closed(int connection, String reason) {
        add(new Event.Closed(nextSeq++, System.currentTimeMillis(), connection, reason));
    }

    /** @param topicNames 토픽 번호 → 이름, 모르는 번호면 없음 */
    public synchronized void exchanged(int connection, long at, long nanos, RequestHeader header, Struct body,
                                       Struct result, byte[] request, byte[] response,
                                       Function<UUID, Optional<String>> topicNames) {
        exchanges++;
        long seq = nextSeq++;
        Optional<Event.Exchange> same = last(connection, header.api())
                .filter(last -> repeated(header.api(), result, last, request));
        long line = seq;
        // 똑같은 커밋은 두 번째부터 - 처음 것은 새 소식
        int repeats = same.isPresent() || quiet(header.api(), result) ? 1 : 0;
        if (same.isPresent() && same.get().repeats() > 0) {
            // 앞의 것을 대신해 같은 줄에
            recent.remove(same.get());
            line = same.get().line();
            repeats = same.get().repeats() + 1;
        }
        add(new Event.Exchange(seq, line, repeats, at, connection, Event.Head.of(header), nanos, keep(request),
                keep(response), result.firstError(), null,
                Narration.of(header, body, result, same.isPresent(), topicNames)));
    }

    /** 처음부터 새 소식이 아닌 요청 - 정상인 하트비트, 새 메시지가 없는 읽기 */
    private static boolean quiet(Api api, Struct result) {
        return switch (api) {
            case HEARTBEAT -> result.firstError() == 0;
            case FETCH -> Narration.nothingNew(result);
            default -> false;
        };
    }

    /** 이 접속의 마지막 요청 - 하트비트와 커밋은 서로 섞여 오므로 같은 종류 중에서 */
    private Optional<Event.Exchange> last(int connection, Api api) {
        for (Iterator<Event> it = recent.descendingIterator(); it.hasNext(); ) {
            if (it.next() instanceof Event.Exchange last && last.connection() == connection
                    && (last.head().apiKey() == api.key() || api == Api.FETCH)) {
                return Optional.of(last);
            }
        }
        return Optional.empty();
    }

    /** 가만히 있는 소비자가 몇 초마다 되풀이하는 요청 - 마지막 하나만 남겨 다른 요청이 밀려나지 않게 */
    private static boolean repeated(Api api, Struct result, Event.Exchange last, byte[] request) {
        if (result.firstError() != 0 || last.error() != 0) {
            return false;
        }
        return switch (api) {
            // 세션 순번이 매번 달라 내용으로는 비교 불가
            case FETCH -> last.repeats() > 0 && last.head().apiKey() == api.key() && Narration.nothingNew(result);
            case HEARTBEAT, OFFSET_COMMIT -> sameContent(last.request().bytes(), request);
            default -> false;
        };
    }

    private static boolean sameContent(byte[] before, byte[] now) {
        return before.length == now.length && Arrays.equals(before, AFTER_CORRELATION_ID, before.length,
                now, AFTER_CORRELATION_ID, now.length);
    }

    /** 응답 없이 접속을 닫은 요청 */
    public synchronized void rejected(int connection, long at, byte[] request, String problem) {
        exchanges++;
        long seq = nextSeq++;
        Event.Head head = Event.Head.of(request);
        add(new Event.Exchange(seq, seq, 0, at, connection, head, 0, keep(request), Event.Kept.NOTHING, 0, problem,
                Narration.rejected(head.apiKey())));
    }

    private static Event.Kept keep(byte[] message) {
        return new Event.Kept(message.length <= MAX_BYTES ? message : Arrays.copyOf(message, MAX_BYTES),
                message.length);
    }

    private void add(Event event) {
        if (recent.size() == CAPACITY) {
            recent.removeFirst();
        }
        recent.addLast(event);
        notifyAll();
    }

    public synchronized long exchanges() {
        return exchanges;
    }

    /** seq 다음 사건들 - 없으면 최대 timeoutMillis 대기 */
    public synchronized List<Event> after(long seq, long timeoutMillis) throws InterruptedException {
        if (nextSeq - 1 <= seq) {
            wait(timeoutMillis);
        }
        List<Event> events = new ArrayList<>();
        for (Event event : recent) {
            if (event.seq() > seq) {
                events.add(event);
            }
        }
        return events;
    }

    /** 밀려났으면 없음 */
    synchronized Optional<Event.Exchange> exchange(long seq) {
        for (Event event : recent) {
            if (event.seq() == seq && event instanceof Event.Exchange exchange) {
                return Optional.of(exchange);
            }
        }
        return Optional.empty();
    }
}
