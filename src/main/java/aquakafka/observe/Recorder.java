package aquakafka.observe;

import aquakafka.protocol.Api;
import aquakafka.protocol.ApiNames;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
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

    private final Deque<Event> recent = new ArrayDeque<>();
    private long nextSeq = 1;
    private long exchanges;

    public synchronized void opened(int connection, String remote) {
        add(new Event.Opened(nextSeq++, System.currentTimeMillis(), connection, remote));
    }

    public synchronized void closed(int connection, String reason) {
        add(new Event.Closed(nextSeq++, System.currentTimeMillis(), connection, reason));
    }

    /** @param topicNames 토픽 번호 → 이름, 모르는 번호면 null */
    public synchronized void exchanged(int connection, long at, long nanos, RequestHeader header, Struct body,
                                       Struct result, byte[] request, byte[] response,
                                       Function<UUID, String> topicNames) {
        exchanges++;
        int emptyFetches = header.api() == Api.FETCH && Narration.nothingNew(result)
                ? takeEmptyFetches(connection) + 1 : 0;
        add(new Event.Exchange(nextSeq++, at, connection, header.api().key(), header.api().label(), header.version(),
                header.correlationId(), header.clientId(), nanos, cut(request), request.length, cut(response),
                response.length, result.firstError(), null, emptyFetches,
                Narration.of(header, body, result, false, topicNames)));
    }

    /** 기다리는 소비자는 0.5초마다 반복 - 마지막 하나만 남겨 다른 요청이 밀려나지 않게 */
    private int takeEmptyFetches(int connection) {
        for (Iterator<Event> it = recent.descendingIterator(); it.hasNext(); ) {
            if (it.next() instanceof Event.Exchange last && last.connection() == connection) {
                if (last.emptyFetches() > 0) {
                    it.remove();
                }
                return last.emptyFetches();
            }
        }
        return 0;
    }

    /** 응답 없이 접속을 닫은 요청 - 종류·버전·번호는 어느 요청이든 자리가 같아 거기까지만 읽음 */
    public synchronized void rejected(int connection, long at, byte[] request, String problem) {
        exchanges++;
        ByteBuffer in = ByteBuffer.wrap(request);
        boolean readable = request.length >= 12;
        int key = readable ? in.getShort(4) : -1;
        add(new Event.Exchange(nextSeq++, at, connection, key, readable ? ApiNames.of(key) : "?",
                readable ? in.getShort(6) : -1, readable ? in.getInt(8) : -1, "", 0, cut(request), request.length,
                null, 0, 0, problem, 0, Narration.rejected(key)));
    }

    private static byte[] cut(byte[] bytes) {
        return bytes.length <= MAX_BYTES ? bytes : Arrays.copyOf(bytes, MAX_BYTES);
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

    /** 밀려났거나 없으면 null */
    synchronized Event.Exchange exchange(long seq) {
        for (Event event : recent) {
            if (event.seq() == seq && event instanceof Event.Exchange exchange) {
                return exchange;
            }
        }
        return null;
    }
}
