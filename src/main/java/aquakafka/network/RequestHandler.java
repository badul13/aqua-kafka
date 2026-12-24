package aquakafka.network;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.broker.Broker;
import aquakafka.observe.Recorder;
import aquakafka.protocol.Api;
import aquakafka.protocol.Struct;

import java.util.concurrent.BlockingQueue;

/** 처리 스레드 - 대기열에서 요청을 꺼내 처리하고 응답은 받은 통신 스레드로 (KafkaRequestHandler) */
final class RequestHandler implements Runnable {

    /** 보낼 것 없이 다음 요청 읽기로 */
    private static final byte[] NO_RESPONSE = {};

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
            broker.handle(request.header(), request.body(), request.connection().host,
                            positions -> request.connection().reads.asked(positions, System.nanoTime()))
                    .thenAccept(result -> respond(request, result))
                    .whenComplete((done, e) -> {
                        if (e != null) {
                            fail(request, e);
                        }
                    });
        } catch (RuntimeException | OutOfMemoryError e) {
            fail(request, e);
        }
    }

    /** 보류했던 응답이면 새 메시지를 저장한 스레드, 마지막 멤버를 처리한 스레드, 시간 초과 스레드에서 */
    private void respond(Request request, Struct result) {
        if (request.header().api() == Api.JOIN_GROUP) {
            // 번호 없이 바로 참가하는 고정 멤버와 옛 버전
            request.connection().member = result.string(MEMBER_ID);
        }
        boolean expected = Broker.expectsResponse(request.header(), request.body());
        byte[] response = expected ? request.header().response(result) : NO_RESPONSE;
        if (!request.connection().fromBroker) {
            // 보내기 전에 기록 - 응답을 받은 클라이언트의 접속 종료보다 앞 순번
            recorder.exchanged(request.connection().id, request.receivedAt(), System.nanoTime() - request.started(),
                    request.header(), request.body(), result, request.frame(), response, broker.topics()::nameOf);
        }
        // 응답을 안 기다리는 클라이언트에게 실패를 알리는 방법은 접속 종료뿐
        if (!expected && result.firstError() != 0) {
            request.processor().drop(request.connection());
        } else {
            request.processor().respond(request.connection(), response);
        }
    }

    private static void fail(Request request, Throwable e) {
        System.err.println("[aqua-kafka] 요청 처리 실패: " + e);
        request.processor().drop(request.connection());
    }
}
