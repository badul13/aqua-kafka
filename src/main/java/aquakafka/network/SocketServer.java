package aquakafka.network;

import aquakafka.broker.Broker;
import aquakafka.observe.ConnectionInfo;
import aquakafka.observe.Recorder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/** 수락 1 → 통신 3 → 대기열 → 처리 8 스레드, 응답은 받은 통신 스레드로 - 개수는 Kafka 기본값 */
public final class SocketServer implements AutoCloseable {

    /** num.network.threads 기본값 */
    private static final int NETWORK_THREADS = 3;
    /** num.io.threads 기본값 */
    private static final int HANDLER_THREADS = 8;
    /** queued.max.requests 기본값 - 다 차면 통신 스레드가 읽기를 멈추고 대기 */
    private static final int QUEUED_REQUESTS = 500;
    private static final long STOP_MILLIS = 1000;

    private final Recorder recorder;
    private final BlockingQueue<Request> requests = new ArrayBlockingQueue<>(QUEUED_REQUESTS);
    private final ServerSocketChannel listener;
    private final List<Processor> processors = new ArrayList<>();
    private final Thread acceptorThread;
    private final List<Thread> networkThreads = new ArrayList<>();
    private final List<Thread> handlerThreads = new ArrayList<>();

    /** 포트 선점까지 - 요청은 start 부터 */
    public SocketServer(String bind, int port, Recorder recorder) throws IOException {
        this.recorder = recorder;
        listener = ServerSocketChannel.open();
        try {
            listener.bind(new InetSocketAddress(bind, port));
            for (int i = 0; i < NETWORK_THREADS; i++) {
                Processor processor = new Processor(requests, recorder);
                processors.add(processor);
                networkThreads.add(new Thread(processor, "network-thread-" + i));
            }
        } catch (IOException | RuntimeException e) {
            listener.close();
            throw e;
        }
        acceptorThread = new Thread(new Acceptor(listener, processors), "acceptor");
    }

    public int port() {
        return listener.socket().getLocalPort();
    }

    public void start(Broker broker) {
        for (int i = 0; i < HANDLER_THREADS; i++) {
            handlerThreads.add(new Thread(new RequestHandler(requests, broker, recorder), "request-handler-" + i));
        }
        handlerThreads.forEach(Thread::start);
        networkThreads.forEach(Thread::start);
        acceptorThread.start();
    }

    /** 지금 열린 접속 - 들어온 순서 */
    public List<ConnectionInfo> connections() {
        return processors.stream().flatMap(Processor::connections)
                .sorted(Comparator.comparingInt(ConnectionInfo::id)).toList();
    }

    /** 앞단부터 차례로 - 처리 스레드가 먼저 멈추면 대기열이 차서 통신 스레드가 못 끝남 */
    @Override
    public void close() {
        try {
            acceptorThread.interrupt();
            closeQuietly(listener);
            acceptorThread.join(STOP_MILLIS);
            processors.forEach(Processor::stop);
            for (Thread thread : networkThreads) {
                thread.join(STOP_MILLIS);
            }
            for (Thread thread : handlerThreads) {
                requests.put(Request.SHUTDOWN);
            }
            for (Thread thread : handlerThreads) {
                thread.join(STOP_MILLIS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static void closeQuietly(AutoCloseable target) {
        try {
            target.close();
        } catch (Exception e) {
            // 닫는 중 - 할 일 없음
        }
    }
}
