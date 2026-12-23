package aquakafka.network;

import aquakafka.protocol.Api;
import aquakafka.protocol.InvalidRequestException;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.locks.ReentrantLock;

/** 다른 브로커로 가는 접속 하나 - 요청은 앞의 응답을 받은 뒤에 하나씩, 끊겼으면 다음 요청 때 다시 접속 */
public final class Peer implements AutoCloseable {

    private static final int CONNECT_TIMEOUT = 1000;
    private static final int MAX_RESPONSE = 100 * 1024 * 1024;

    private final String host;
    private final int port;
    private final String clientId;
    /** 가상 스레드에서도 부름 - synchronized 는 기다리는 동안 실제 스레드를 붙잡음 */
    private final ReentrantLock lock = new ReentrantLock();
    private volatile Socket socket;
    private volatile boolean closed;
    private int correlationId;

    /** @param clientId 상대의 화면에 보이는 이름 */
    public Peer(String host, int port, String clientId) {
        this.host = host;
        this.port = port;
        this.clientId = clientId;
    }

    /** @throws IOException 접속 실패, 끊김, timeout 안에 응답 없음 */
    public Struct send(Api api, Struct body, int timeout) throws IOException {
        lock.lock();
        try {
            Socket connected = connect(Math.min(timeout, CONNECT_TIMEOUT));
            connected.setSoTimeout(timeout);
            RequestHeader header = new RequestHeader(api, api.maxVersion(), ++correlationId, clientId);
            connected.getOutputStream().write(header.request(body));
            DataInputStream in = new DataInputStream(connected.getInputStream());
            int size = in.readInt();
            if (size < 0 || size > MAX_RESPONSE) {
                throw new IOException("있을 수 없는 응답 크기 " + size);
            }
            byte[] response = new byte[size];
            in.readFully(response);
            return header.readResponse(ByteBuffer.wrap(response));
        } catch (InvalidRequestException e) {
            disconnect();
            throw new IOException(e.getMessage(), e);
        } catch (IOException | RuntimeException e) {
            // 늦게 온 응답을 다음 요청의 것으로 읽지 않게
            disconnect();
            throw e;
        } finally {
            lock.unlock();
        }
    }

    private Socket connect(int timeout) throws IOException {
        if (closed) {
            throw new IOException("닫힌 접속");
        }
        if (socket == null) {
            Socket opened = new Socket();
            socket = opened;
            opened.setTcpNoDelay(true);
            opened.connect(new InetSocketAddress(host, port), timeout);
        }
        return socket;
    }

    private void disconnect() {
        Socket opened = socket;
        socket = null;
        if (opened != null) {
            SocketServer.closeQuietly(opened);
        }
    }

    /** 응답을 기다리던 send 도 바로 끝남 */
    @Override
    public void close() {
        closed = true;
        disconnect();
    }
}
