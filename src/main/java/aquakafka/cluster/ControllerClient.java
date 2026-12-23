package aquakafka.cluster;

import aquakafka.network.Peer;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.raft.Voter;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 지금 일하는 컨트롤러에게 요청 보내기 - 바뀌었으면 새 컨트롤러에게 다시 (NodeToControllerChannelManager)
 * 접속은 용도마다 따로 - 오래 걸리는 요청이 하트비트를 막지 않게
 */
public final class ControllerClient implements AutoCloseable {

    private static final int RETRY_MILLIS = 50;

    private final int nodeId;
    private final Controller local;
    private final Map<Integer, Peer> peers = new HashMap<>();
    private final ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
    private volatile boolean closed;

    /** @param purpose 상대에게 보이는 이름에 붙음 */
    public ControllerClient(ClusterConfig config, Controller local, String purpose) {
        this.nodeId = config.nodeId();
        this.local = local;
        for (Voter voter : config.voters()) {
            if (voter.id() != nodeId) {
                peers.put(voter.id(), new Peer(voter.host(), voter.port(), purpose + "-" + nodeId));
            }
        }
    }

    /** @return timeout 안에 답을 못 받으면 TimeoutException 으로 실패 */
    public CompletableFuture<Struct> send(Api api, Struct body, int timeout) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return exchange(api, body, timeout);
            } catch (TimeoutException e) {
                throw new CompletionException(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            }
        }, calls);
    }

    private Struct exchange(Api api, Struct body, int timeout) throws TimeoutException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        while (!closed) {
            int left = (int) TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (left <= 0) {
                break;
            }
            Struct answer = ask(local.leader(), api, body, left);
            if (answer != null && answer.int16("ErrorCode") != ErrorCode.NOT_CONTROLLER.code()) {
                return answer;
            }
            Thread.sleep(RETRY_MILLIS);
        }
        throw new TimeoutException(api + " - 컨트롤러 응답 없음");
    }

    /** @return 답을 못 받았으면 null */
    private Struct ask(int leader, Api api, Struct body, int timeout) throws InterruptedException {
        try {
            if (leader == nodeId) {
                return local.handle(api, body).get(timeout, TimeUnit.MILLISECONDS);
            }
            Peer peer = peers.get(leader);
            return peer == null ? null : peer.send(api, body, timeout);
        } catch (IOException | ExecutionException | TimeoutException e) {
            return null;
        }
    }

    /**
     * 클라이언트의 요청을 그대로 감싸 전달 (ForwardingManager)
     *
     * @param clientHost "/127.0.0.1" 모양
     */
    public CompletableFuture<Struct> forward(RequestHeader header, Struct body, String clientHost, int timeout) {
        byte[] framed = header.request(body);
        byte[] address;
        try {
            address = InetAddress.getByName(clientHost.substring(clientHost.indexOf('/') + 1)).getAddress();
        } catch (IOException e) {
            address = new byte[0];
        }
        Struct envelope = new Struct().set("RequestData", ByteBuffer.wrap(framed, 4, framed.length - 4).slice())
                .set("ClientHostAddress", ByteBuffer.wrap(address));
        return send(Api.ENVELOPE, envelope, timeout).thenApply(answer -> {
            int error = answer.int16("ErrorCode");
            if (error != 0) {
                throw new IllegalStateException("컨트롤러의 거절 " + ErrorCode.of(error));
            }
            return header.readResponse(answer.bytes("ResponseData").duplicate());
        });
    }

    @Override
    public void close() {
        closed = true;
        peers.values().forEach(Peer::close);
        calls.shutdownNow();
    }
}
