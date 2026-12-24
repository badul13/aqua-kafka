package aquakafka.network;

import aquakafka.observe.ConnectionInfo;
import aquakafka.protocol.InvalidRequestException;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Arrays;
import java.util.Optional;

/** 접속 하나 - 요청은 길이 4바이트 + 내용, 통신 스레드 하나가 전담 */
final class Connection {

    /** socket.request.max.bytes 기본값 */
    private static final int MAX_REQUEST = 100 * 1024 * 1024;
    /** 길이만 크게 적은 요청이 메모리를 잡지 않게 - 받은 만큼만 늘림 */
    private static final int FIRST_CHUNK = 64 * 1024;
    private static final int UNKNOWN = -1;

    final int id;
    final SocketChannel channel;
    final String remote;
    /** "/127.0.0.1" 모양 - 그룹 멤버 정보에 남는 주소 */
    final String host;
    long lastActive = System.nanoTime();
    /** 화면 스레드도 읽음 */
    volatile int requests;
    volatile String client = "";
    volatile String software = "";
    /** 이 접속으로 그룹에 참가해 하트비트를 보내는 멤버의 번호 */
    volatile String member = "";
    final ReadPositions reads = new ReadPositions();
    /** 다른 브로커의 접속 - 화면에서 제외 */
    volatile boolean fromBroker;
    /** 화면에 접속을 알렸는지 - 첫 요청을 봐야 누구인지 앎, 통신 스레드만 */
    boolean announced;

    private final long openedAt = System.currentTimeMillis();
    private byte[] frame = new byte[4];
    private int filled;
    /** 길이 4바이트 포함 - 길이를 읽기 전이면 UNKNOWN */
    private int frameSize = UNKNOWN;
    private ByteBuffer out;

    Connection(int id, SocketChannel channel, InetSocketAddress remote) {
        this.id = id;
        this.channel = channel;
        this.remote = remote.getAddress().getHostAddress() + ":" + remote.getPort();
        host = remote.getAddress().toString();
    }

    ConnectionInfo info() {
        return new ConnectionInfo(id, remote, openedAt, client, software, member, requests, reads.all());
    }

    /** 요청 하나가 다 모였을 때만 - 길이 4바이트 포함 전체 */
    Optional<byte[]> read() throws IOException {
        if (frameSize == UNKNOWN) {
            if (!fill(4)) {
                return Optional.empty();
            }
            frameSize = 4 + checkSize(ByteBuffer.wrap(frame).getInt());
        }
        if (!fill(frameSize)) {
            return Optional.empty();
        }
        byte[] complete = Arrays.copyOf(frame, frameSize);
        frame = new byte[4];
        filled = 0;
        frameSize = UNKNOWN;
        return Optional.of(complete);
    }

    private static int checkSize(int size) {
        if (size < 0) {
            throw new InvalidRequestException("Invalid receive (size = " + size + ")");
        }
        if (size > MAX_REQUEST) {
            throw new InvalidRequestException("Invalid receive (size = " + size + " larger than " + MAX_REQUEST + ")");
        }
        return size;
    }

    /** target 바이트까지 다 찼으면 true, 더 올 때까지 기다려야 하면 false */
    private boolean fill(int target) throws IOException {
        while (filled < target) {
            if (filled == frame.length) {
                frame = Arrays.copyOf(frame, (int) Math.min(target, Math.max(FIRST_CHUNK, frame.length * 2L)));
            }
            int count = channel.read(ByteBuffer.wrap(frame, filled, frame.length - filled));
            if (count < 0) {
                throw new EOFException();
            }
            if (count == 0) {
                return false;
            }
            filled += count;
        }
        return true;
    }

    void respond(byte[] response) {
        out = ByteBuffer.wrap(response);
    }

    /** 다 보냈으면 true */
    boolean flush() throws IOException {
        channel.write(out);
        if (out.hasRemaining()) {
            return false;
        }
        out = null;
        return true;
    }
}
