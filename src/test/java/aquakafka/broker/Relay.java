package aquakafka.broker;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** 브로커 하나 앞의 중계 - 브로커끼리의 연결만 끊어, 살아 있지만 서로 못 보는 상황을 만듦 */
final class Relay implements AutoCloseable {

    /** @param from 접속한 브로커 */
    private record Link(int from, Socket caller, Socket target) {

        void close() {
            closeQuietly(caller);
            closeQuietly(target);
        }
    }

    private final int id;
    private final int targetPort;
    private final Set<Integer> isolated;
    private final ServerSocket listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final Set<Link> links = ConcurrentHashMap.newKeySet();

    /** @param isolated 나머지와 끊긴 브로커들 - 바꾼 뒤에는 cut 으로 */
    Relay(int id, int targetPort, Set<Integer> isolated) throws IOException {
        this.id = id;
        this.targetPort = targetPort;
        this.isolated = isolated;
        Thread.startVirtualThread(this::accept);
    }

    int port() {
        return listener.getLocalPort();
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket caller = listener.accept();
                Thread.startVirtualThread(() -> connect(caller));
            } catch (IOException e) {
                // 닫힘
            }
        }
    }

    /** 첫 요청의 클라이언트 이름 끝에 브로커 번호가 붙어 있음 */
    private void connect(Socket caller) {
        try {
            DataInputStream in = new DataInputStream(caller.getInputStream());
            ByteArrayOutputStream head = new ByteArrayOutputStream();
            DataOutputStream copy = new DataOutputStream(head);
            // 길이, 종류와 버전, 순번
            for (int i = 0; i < 3; i++) {
                copy.writeInt(in.readInt());
            }
            byte[] name = new byte[in.readShort()];
            in.readFully(name);
            copy.writeShort(name.length);
            copy.write(name);
            String clientId = new String(name, StandardCharsets.UTF_8);
            Link link = new Link(Integer.parseInt(clientId.substring(clientId.lastIndexOf('-') + 1)), caller,
                    new Socket(InetAddress.getLoopbackAddress(), targetPort));
            links.add(link);
            if (isCut(link)) {
                link.close();
                return;
            }
            link.target.getOutputStream().write(head.toByteArray());
            Thread.startVirtualThread(() -> pump(link, link.target, link.caller));
            pump(link, link.caller, link.target);
        } catch (IOException e) {
            closeQuietly(caller);
        }
    }

    private void pump(Link link, Socket from, Socket to) {
        try {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (IOException e) {
            // 어느 한쪽이 끊음
        }
        link.close();
        links.remove(link);
    }

    private boolean isCut(Link link) {
        return isolated.contains(id) || isolated.contains(link.from);
    }

    /** 끊어야 하는 접속을 끊음 */
    void cut() {
        links.stream().filter(this::isCut).forEach(Link::close);
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // 이미 끊김
        }
    }

    @Override
    public void close() throws IOException {
        listener.close();
        links.forEach(Link::close);
    }
}
