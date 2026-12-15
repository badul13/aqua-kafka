package aquakafka.network;

import aquakafka.broker.Broker;
import aquakafka.observe.Recorder;
import aquakafka.protocol.Struct;

import java.util.concurrent.BlockingQueue;

/** 처리 스레드 - 대기열에서 요청을 꺼내 처리하고 응답은 받은 통신 스레드로 (KafkaRequestHandler) */
final class RequestHandler implements Runnable {

    private final BlockingQueue<Request> requests;
    private final Broker broker;
    private final Recorder recorder;

    RequestHandler(BlockingQueue<Request> requests, Broker broker, Recorder recorder) {
        this.requests = requests;
        this.broker = broker;
        this.recorder = recorder;
    }

    @Override
    public void run() {
        try {
            for (Request request = requests.take(); request != Request.SHUTDOWN; request = requests.take()) {
                handle(request);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void handle(Request request) {
        try {
            Struct result = broker.handle(request.header(), request.body());
            byte[] response = request.header().response(result);
            // 보내기 전에 기록 - 응답을 받은 클라이언트의 접속 종료보다 앞 순번
            recorder.exchanged(request.connection().id, request.receivedAt(), System.nanoTime() - request.started(),
                    request.header(), request.body(), result, request.frame(), response);
            request.processor().respond(request.connection(), response);
        } catch (RuntimeException | OutOfMemoryError e) {
            System.err.println("[aqua-kafka] 요청 처리 실패: " + e);
            request.processor().respond(request.connection(), null);
        }
    }
}
