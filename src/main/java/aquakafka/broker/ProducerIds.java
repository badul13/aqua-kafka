package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.Struct;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** 중복 방지용 프로듀서 번호 - 컨트롤러에게서 1000개씩 받아 하나씩 (RPCProducerIdManager) */
final class ProducerIds {

    private final Supplier<CompletableFuture<Struct>> allocate;
    private final Deque<CompletableFuture<Long>> waiting = new ArrayDeque<>();
    private long next;
    private long end;
    private boolean asking;

    /** @param allocate 다음 묶음을 받는 요청 */
    ProducerIds(Supplier<CompletableFuture<Struct>> allocate) {
        this.allocate = allocate;
    }

    /** @return 남은 번호가 없으면 다음 묶음을 받은 뒤에 끝남 - 못 받으면 실패 */
    CompletableFuture<Long> next() {
        CompletableFuture<Long> id = new CompletableFuture<>();
        synchronized (this) {
            if (next < end) {
                return CompletableFuture.completedFuture(next++);
            }
            waiting.add(id);
            if (asking) {
                return id;
            }
            asking = true;
        }
        ask();
        return id;
    }

    private void ask() {
        allocate.get().whenComplete((block, e) -> {
            boolean received = e == null && block.int16(ERROR_CODE) == 0;
            Deque<CompletableFuture<Long>> ready = new ArrayDeque<>();
            long first;
            boolean more;
            synchronized (this) {
                if (received) {
                    next = block.int64(PRODUCER_ID_START);
                    end = next + block.int32(PRODUCER_ID_LEN);
                }
                first = next;
                while (!waiting.isEmpty() && (!received || next < end)) {
                    ready.add(waiting.remove());
                    next += received ? 1 : 0;
                }
                more = !waiting.isEmpty();
                asking = more;
            }
            long id = first;
            for (CompletableFuture<Long> one : ready) {
                if (received) {
                    one.complete(id++);
                } else {
                    one.completeExceptionally(new IllegalStateException("프로듀서 번호 할당 실패"));
                }
            }
            if (more) {
                ask();
            }
        });
    }
}
