package aquakafka.network;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.observe.ConnectionInfo;
import aquakafka.observe.Recorder;
import aquakafka.protocol.Api;
import aquakafka.protocol.Codec;
import aquakafka.protocol.FetchSource;
import aquakafka.protocol.InvalidRequestException;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Stream;

/**
 * 통신 스레드 - 맡은 접속들의 요청 읽기와 응답 쓰기 (SocketServer.Processor)
 * 접속마다 요청 하나씩 - 응답이 다 나갈 때까지 그 접속은 읽지 않아 응답 순서 유지, 다른 접속을 밀어내지 않음
 */
final class Processor implements Runnable {

    /** Processor.ConnectionQueueSize */
    private static final int NEW_CONNECTIONS = 20;
    /** connections.max.idle.ms 기본값 */
    private static final long MAX_IDLE_NANOS = 600_000L * 1_000_000;
    private static final long POLL_MILLIS = 300;
    /** 다른 브로커가 사본을 채울 때도 쓰는 요청 */
    private static final Set<Api> READS = Set.of(Api.FETCH, Api.LIST_OFFSETS);

    /** @param next 처리가 끝난 접속에 할 일 - 이 스레드에서 */
    private record Handled(Connection connection, Runnable next) {
    }

    private final BlockingQueue<Request> requests;
    private final Recorder recorder;
    private final Selector selector;
    private final BlockingQueue<Connection> newConnections = new ArrayBlockingQueue<>(NEW_CONNECTIONS);
    private final Queue<Handled> handled = new ConcurrentLinkedQueue<>();
    /** 바꾸는 쪽은 이 스레드뿐, 화면 스레드는 읽기만 */
    private final Map<Integer, Connection> connections = new ConcurrentSkipListMap<>();
    private volatile boolean running = true;

    Processor(BlockingQueue<Request> requests, Recorder recorder) throws IOException {
        this.requests = requests;
        this.recorder = recorder;
        selector = Selector.open();
    }

    /** 자리가 없으면 false */
    boolean offer(Connection connection) {
        boolean added = newConnections.offer(connection);
        selector.wakeup();
        return added;
    }

    void put(Connection connection) throws InterruptedException {
        newConnections.put(connection);
        selector.wakeup();
    }

    /** @param response 빈 배열이면 응답 없이 다음 요청으로 */
    void respond(Connection connection, byte[] response) {
        finish(connection, () -> {
            connection.respond(response);
            connection.channel.keyFor(selector).interestOps(SelectionKey.OP_WRITE);
        });
    }

    /** 응답 없이 접속 종료 */
    void drop(Connection connection) {
        finish(connection, () -> close(connection, "request failed"));
    }

    private void finish(Connection connection, Runnable next) {
        handled.add(new Handled(connection, next));
        selector.wakeup();
    }

    void stop() {
        running = false;
        selector.wakeup();
    }

    Stream<ConnectionInfo> connections() {
        return connections.values().stream().filter(connection -> !connection.fromBroker).map(Connection::info);
    }

    @Override
    public void run() {
        while (running) {
            registerNewConnections();
            finishHandled();
            try {
                selector.select(this::ready, POLL_MILLIS);
            } catch (IOException e) {
                System.err.println("[aqua-kafka] select 실패: " + e.getMessage());
            }
            closeIdle();
        }
        registerNewConnections();
        connections.values().forEach(connection -> close(connection, "server stopped"));
        SocketServer.closeQuietly(selector);
    }

    private void registerNewConnections() {
        for (Connection connection = newConnections.poll(); connection != null; connection = newConnections.poll()) {
            connections.put(connection.id, connection);
            try {
                connection.channel.register(selector, SelectionKey.OP_READ, connection);
            } catch (IOException e) {
                close(connection, null);
            }
        }
    }

    private void finishHandled() {
        for (Handled one = handled.poll(); one != null; one = handled.poll()) {
            // 처리하는 동안 닫힌 접속은 제외
            if (connections.containsKey(one.connection.id)) {
                one.next.run();
            }
        }
    }

    private void ready(SelectionKey key) {
        Connection connection = (Connection) key.attachment();
        connection.lastActive = System.nanoTime();
        try {
            if (key.isWritable()) {
                if (connection.flush()) {
                    key.interestOps(SelectionKey.OP_READ);
                }
            } else {
                Optional<byte[]> frame = connection.read();
                if (frame.isPresent()) {
                    key.interestOps(0);
                    requests.put(parse(connection, frame.get()));
                }
            }
        } catch (InvalidRequestException e) {
            close(connection, e.getMessage());
        } catch (IOException e) {
            // 상대가 닫음 - 정상 종료(EOF)와 강제 종료(connection reset) 모두
            close(connection, null);
        } catch (RuntimeException | OutOfMemoryError e) {
            // 한 접속의 문제로 맡은 접속 전체가 멈추지 않게
            System.err.println("[aqua-kafka] 요청 읽기 실패: " + e);
            close(connection, e.toString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    /** 해석 불가 - 응답 없이 접속 종료 (processCompletedReceives) */
    private Request parse(Connection connection, byte[] frame) {
        long receivedAt = System.currentTimeMillis();
        long started = System.nanoTime();
        connection.requests++;
        ByteBuffer in = ByteBuffer.wrap(frame).position(4);
        try {
            RequestHeader header = RequestHeader.read(in, Spans.NONE);
            connection.client = header.clientId();
            Struct body = header.unsupportedVersion() ? new Struct()
                    : Codec.read(header.api().request(), header.version(), in, Spans.NONE);
            connection.fromBroker |= header.api().internal()
                    || READS.contains(header.api()) && FetchSource.of(body).follower();
            announce(connection);
            if (header.api() == Api.API_VERSIONS && !header.unsupportedVersion() && header.version() >= 3) {
                connection.software = body.string(CLIENT_SOFTWARE_NAME) + " " + body.string(CLIENT_SOFTWARE_VERSION);
            }
            switch (header.api()) {
                case JOIN_GROUP, SYNC_GROUP, HEARTBEAT -> connection.member = body.string(MEMBER_ID);
                default -> {
                }
            }
            return new Request(this, connection, header, body, frame, receivedAt, started);
        } catch (InvalidRequestException e) {
            announce(connection);
            recorder.rejected(connection.id, receivedAt, frame, e.getMessage());
            throw e;
        }
    }

    private void announce(Connection connection) {
        if (!connection.announced && !connection.fromBroker) {
            connection.announced = true;
            recorder.opened(connection.id, connection.remote);
        }
    }

    private void closeIdle() {
        long now = System.nanoTime();
        for (Connection connection : connections.values()) {
            if (now - connection.lastActive > MAX_IDLE_NANOS) {
                close(connection, "idle");
            }
        }
    }

    /** @param reason 서버가 닫은 이유 - 상대가 닫았으면 null */
    private void close(Connection connection, String reason) {
        connections.remove(connection.id);
        SocketServer.closeQuietly(connection.channel);
        if (!connection.fromBroker) {
            // 아무것도 안 보내고 끊은 접속도 다녀간 것은 표시
            announce(connection);
            recorder.closed(connection.id, reason);
        }
    }
}
