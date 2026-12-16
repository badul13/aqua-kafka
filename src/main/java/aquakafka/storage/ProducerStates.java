package aquakafka.storage;

import aquakafka.protocol.ErrorCode;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;

/**
 * 프로듀서별 마지막 배치들 - 재전송 중복과 빠진 순번 찾기 (ProducerStateManager)
 * 파티션 로그의 락 안에서만 사용
 */
final class ProducerStates {

    /** 응답을 안 기다리고 보낼 수 있는 배치 수의 상한과 같음 (ProducerStateEntry.NUM_BATCHES_TO_RETAIN) */
    private static final int REMEMBERED = 5;

    /** 이미 저장한 배치 */
    record Stored(int baseSequence, int lastSequence, long baseOffset, long maxTimestamp) {
    }

    private record State(short epoch, Deque<Stored> batches) {
    }

    private final Map<Long, State> states = new HashMap<>();

    /** 같은 배치를 이미 저장했으면 그 기록, 아니면 null */
    Stored duplicateOf(RecordBatch batch) {
        State state = states.get(batch.producerId());
        if (state == null || state.epoch != batch.producerEpoch()) {
            return null;
        }
        return state.batches.stream().filter(stored -> stored.baseSequence == batch.baseSequence()
                && stored.lastSequence == batch.lastSequence()).findFirst().orElse(null);
    }

    /** 모르는 프로듀서의 순번은 검사하지 않음 - 비교할 기록 없음 */
    void check(RecordBatch batch) {
        State state = states.get(batch.producerId());
        if (state == null) {
            return;
        }
        if (batch.producerEpoch() < state.epoch) {
            throw new BatchRejected(ErrorCode.INVALID_PRODUCER_EPOCH, "Epoch of producer " + batch.producerId()
                    + " is " + batch.producerEpoch() + ", which is < the last seen epoch " + state.epoch);
        }
        int expected = batch.producerEpoch() != state.epoch ? 0
                : state.batches.getLast().lastSequence + 1 & Integer.MAX_VALUE;
        if (batch.baseSequence() != expected) {
            throw new BatchRejected(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, "Out of order sequence number for producer "
                    + batch.producerId() + ": " + batch.baseSequence() + " (incoming seq. number), " + expected
                    + " (expected)");
        }
    }

    /** @param batch 오프셋까지 정해진 배치 */
    void add(RecordBatch batch) {
        State state = states.get(batch.producerId());
        if (state == null || state.epoch != batch.producerEpoch()) {
            state = new State(batch.producerEpoch(), new ArrayDeque<>(REMEMBERED));
            states.put(batch.producerId(), state);
        }
        if (state.batches.size() == REMEMBERED) {
            state.batches.removeFirst();
        }
        state.batches.addLast(new Stored(batch.baseSequence(), batch.lastSequence(), batch.baseOffset(),
                batch.maxTimestamp()));
    }
}
