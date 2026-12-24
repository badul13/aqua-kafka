package aquakafka.raft;

import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;

/** 확정된 기록과 리더가 된 일을 listener 에게 차례로 전하는 스레드 */
final class Delivery implements Runnable {

    private static final int READ_BYTES = 1024 * 1024;
    private static final int RETRY_MILLIS = 500;

    /** 다음에 전할 것 */
    sealed interface Step {

        /** 아직 안 전한 확정된 기록이 있음 */
        record Committed() implements Step {
        }

        record Elected(int epoch) implements Step {
        }

        record Resigned() implements Step {
        }

        /** 다 전했고 더 생기지도 않음 */
        record Finished() implements Step {
        }
    }

    interface Source {

        /**
         * 전할 것이 생길 때까지 기다림
         *
         * @param delivered 이 앞까지는 전함
         * @param leading   리더가 됐다고 전한 임기 - 아니면 -1
         */
        Step next(long delivered, int leading) throws InterruptedException;
    }

    private final PartitionLog log;
    private final Quorum.Listener listener;
    private final Source source;
    private long delivered;
    private int leading = QuorumState.NOBODY;

    Delivery(PartitionLog log, Quorum.Listener listener, Source source) {
        this.log = log;
        this.listener = listener;
        this.source = source;
    }

    @Override
    public void run() {
        try {
            Step step = source.next(delivered, leading);
            while (!(step instanceof Step.Finished)) {
                try {
                    deliver(step);
                } catch (IOException | RuntimeException e) {
                    System.err.println("[aqua-kafka] 메타데이터 반영 실패: " + e);
                    Thread.sleep(RETRY_MILLIS);
                }
                step = source.next(delivered, leading);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void deliver(Step step) throws IOException {
        switch (step) {
            case Step.Committed() -> deliverRecords();
            case Step.Elected(int epoch) -> {
                leading = epoch;
                listener.elected(epoch);
            }
            case Step.Resigned() -> {
                leading = QuorumState.NOBODY;
                listener.resigned();
            }
            case Step.Finished() -> {
            }
        }
    }

    private void deliverRecords() throws IOException {
        ByteBuffer in = log.read(delivered, READ_BYTES, true).orElseThrow().records();
        for (RecordBatch batch : RecordBatch.all(in)) {
            if (batch.lastOffset() >= log.highWatermark()) {
                break;
            }
            listener.committed(batch);
            delivered = batch.lastOffset() + 1;
        }
        if (delivered >= log.highWatermark()) {
            listener.caughtUp();
        }
    }
}
