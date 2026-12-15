package aquakafka.network;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.List;

/** 수락 스레드 - 새 접속을 통신 스레드에 돌아가며 배정 (SocketServer.Acceptor) */
final class Acceptor implements Runnable {

    private final ServerSocketChannel listener;
    private final List<Processor> processors;
    private int nextId = 1;
    private int nextProcessor;

    Acceptor(ServerSocketChannel listener, List<Processor> processors) {
        this.listener = listener;
        this.processors = processors;
    }

    /** 끝내기 - 스레드 인터럽트 또는 listener 닫기 */
    @Override
    public void run() {
        while (listener.isOpen()) {
            try {
                SocketChannel channel = listener.accept();
                try {
                    assign(configure(channel));
                } catch (IOException | InterruptedException e) {
                    channel.close();
                    throw e;
                }
            } catch (IOException e) {
                if (listener.isOpen()) {
                    System.err.println("[aqua-kafka] 접속 수락 실패: " + e.getMessage());
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private Connection configure(SocketChannel channel) throws IOException {
        channel.configureBlocking(false);
        channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
        channel.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
        InetSocketAddress remote = (InetSocketAddress) channel.getRemoteAddress();
        return new Connection(nextId++, channel, remote.getAddress().getHostAddress() + ":" + remote.getPort());
    }

    /** 자리 있는 다음 스레드로, 전부 찼으면 마지막에 본 스레드에 자리가 날 때까지 대기 */
    private void assign(Connection connection) throws InterruptedException {
        for (int left = processors.size(); left > 1; left--) {
            if (next().offer(connection)) {
                return;
            }
        }
        next().put(connection);
    }

    private Processor next() {
        Processor processor = processors.get(nextProcessor);
        nextProcessor = (nextProcessor + 1) % processors.size();
        return processor;
    }
}
