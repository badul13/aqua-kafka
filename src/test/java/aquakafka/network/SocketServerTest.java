package aquakafka.network;

import aquakafka.broker.Broker;
import aquakafka.broker.Node;
import aquakafka.broker.Nodes;
import aquakafka.broker.ReadPosition;
import aquakafka.group.GroupConfig;
import aquakafka.observe.DashboardServer;
import aquakafka.observe.Event;
import aquakafka.observe.Recorder;
import aquakafka.storage.Batches;
import aquakafka.storage.LogConfig;
import aquakafka.storage.RecordBatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class SocketServerTest {

    private final Recorder recorder = new Recorder();
    @TempDir
    private Path data;
    private Node node;
    private SocketServer server;
    private Broker broker;

    @BeforeEach
    void start() throws IOException {
        server = new SocketServer("127.0.0.1", 0, recorder);
        node = Nodes.create(data, server.port(), 1, true, LogConfig.DEFAULT,
                new GroupConfig(1, 0, 6_000, 60_000, 10, 60_000, 60_000));
        broker = node.broker();
        server.start(broker);
        node.start();
    }

    @AfterEach
    void stop() {
        node.leave();
        server.close();
        node.close();
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(10_000);
        return socket;
    }

    /** 길이 + 옛 형식 머리 + 본문 */
    private static byte[] frame(int api, int version, int correlationId, byte... body) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(10 + 1 + body.length);
        out.writeShort(api);
        out.writeShort(version);
        out.writeInt(correlationId);
        out.writeShort(1);
        out.writeByte('t');
        out.write(body);
        return bytes.toByteArray();
    }

    private static int readCorrelationId(DataInputStream in) throws IOException {
        byte[] body = new byte[in.readInt()];
        in.readFully(body);
        return (body[0] & 255) << 24 | (body[1] & 255) << 16 | (body[2] & 255) << 8 | body[3] & 255;
    }

    @Test
    void 한_번에_보낸_요청_여러_개를_순서대로_응답() throws IOException {
        try (Socket socket = connect()) {
            ByteArrayOutputStream all = new ByteArrayOutputStream();
            for (int i = 0; i < 200; i++) {
                all.write(frame(18, 0, i));
            }
            socket.getOutputStream().write(all.toByteArray());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            for (int i = 0; i < 200; i++) {
                assertEquals(i, readCorrelationId(in));
            }
        }
    }

    @Test
    void 한_바이트씩_나눠_와도_하나의_요청() throws Exception {
        try (Socket socket = connect()) {
            socket.setTcpNoDelay(true);
            for (byte b : frame(18, 0, 77)) {
                socket.getOutputStream().write(b);
                Thread.sleep(2);
            }
            assertEquals(77, readCorrelationId(new DataInputStream(socket.getInputStream())));
        }
    }

    @Test
    void 번호_없이_참가한_접속도_그룹의_멤버로_표시() throws Exception {
        ByteArrayOutputStream name = new ByteArrayOutputStream();
        new DataOutputStream(name).writeUTF("group");
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(body);
        name.writeTo(out);
        out.writeInt(10_000);
        out.writeInt(10_000);
        out.writeUTF("");
        out.writeUTF("consumer");
        out.writeInt(1);
        out.writeUTF("range");
        out.writeInt(0);
        try (Socket socket = connect()) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            // 담당 브로커를 물을 때 그룹을 저장할 토픽이 생김
            socket.getOutputStream().write(frame(10, 0, 1, name.toByteArray()));
            assertEquals(1, readCorrelationId(in));
            while (!node.topics().contains("__consumer_offsets")) {
                Thread.sleep(5);
            }
            socket.getOutputStream().write(frame(11, 2, 2, body.toByteArray()));
            assertEquals(2, readCorrelationId(in));
            assertEquals(broker.groups().getFirst().members().getFirst().id(),
                    server.connections().getFirst().member());
        }
    }

    @Test
    void 응답을_안_읽어도_다른_접속은_정상() throws Exception {
        node.createTopic("wide", 1_000);
        try (Socket slow = connect(); Socket other = connect()) {
            byte[] all = {-1, -1, -1, -1};
            int count = 200; // 응답 약 5MB 어치 - 소켓 버퍼보다 큼
            Thread writer = Thread.startVirtualThread(() -> {
                try {
                    for (int i = 0; i < count; i++) {
                        slow.getOutputStream().write(frame(3, 1, i, all));
                    }
                } catch (IOException e) {
                    // 아래 순서 확인에서 드러남
                }
            });
            other.getOutputStream().write(frame(18, 0, 5));
            assertEquals(5, readCorrelationId(new DataInputStream(other.getInputStream())));
            DataInputStream in = new DataInputStream(slow.getInputStream());
            for (int i = 0; i < count; i++) {
                assertEquals(i, readCorrelationId(in));
            }
            writer.join();
        }
    }

    @Test
    void 쉬지_않고_보내는_접속이_있어도_다른_접속은_정상() throws Exception {
        try (Socket flood = connect()) {
            ByteArrayOutputStream chunk = new ByteArrayOutputStream();
            for (int i = 0; i < 1000; i++) {
                chunk.write(frame(18, 0, i));
            }
            Thread writer = Thread.startVirtualThread(() -> {
                try {
                    while (true) {
                        flood.getOutputStream().write(chunk.toByteArray());
                    }
                } catch (IOException e) {
                    // 시험이 끝나 닫힘
                }
            });
            Thread reader = Thread.startVirtualThread(() -> {
                try {
                    flood.getInputStream().transferTo(OutputStream.nullOutputStream());
                } catch (IOException e) {
                    // 시험이 끝나 닫힘
                }
            });
            // 통신 스레드 수보다 많이 - 적어도 하나는 flood 와 같은 스레드
            for (int i = 0; i < 6; i++) {
                try (Socket other = connect()) {
                    other.getOutputStream().write(frame(18, 0, i));
                    assertEquals(i, readCorrelationId(new DataInputStream(other.getInputStream())));
                }
            }
            assertTrue(writer.isAlive() && reader.isAlive());
        }
    }

    @Test
    void 새_메시지를_기다리는_접속이_처리_스레드보다_많아도_다른_접속은_정상() throws IOException {
        node.createTopic("t", 1);
        // Fetch v4 - 60초, 최소 1바이트, t 의 파티션 0 을 처음부터
        byte[] wait = HexFormat.of().parseHex("ffffffff" + "0000ea60" + "00000001" + "00100000" + "00"
                + "00000001" + "000174" + "00000001" + "00000000" + "0000000000000000" + "00100000");
        List<Socket> waiting = new ArrayList<>();
        try (Socket other = connect()) {
            for (int i = 0; i < 20; i++) {
                waiting.add(connect());
                waiting.getLast().getOutputStream().write(frame(1, 4, i, wait));
            }
            other.getOutputStream().write(frame(18, 0, 5));
            assertEquals(5, readCorrelationId(new DataInputStream(other.getInputStream())));
        } finally {
            for (Socket socket : waiting) {
                socket.close();
            }
        }
    }

    @Test
    void 새_메시지를_기다리는_동안에도_읽는_위치가_보임() throws Exception {
        node.createTopic("t", 1);
        node.topics().all().getFirst().partitions().getFirst().replica()
                .append(RecordBatch.next(Batches.of(1, "a", "b", "c")).orElseThrow(), false);
        // Fetch v4 - 60초, 최소 1바이트, t 의 파티션 0 을 오프셋 3부터, 없는 파티션 7
        byte[] wait = HexFormat.of().parseHex("ffffffff" + "0000ea60" + "00000001" + "00100000" + "00"
                + "00000001" + "000174" + "00000002" + "00000000" + "0000000000000003" + "00100000"
                + "00000007" + "0000000000000000" + "00100000");
        try (Socket socket = connect()) {
            socket.getOutputStream().write(frame(1, 4, 1, wait));
            List<ReadPosition> reads = List.of();
            while (reads.isEmpty()) {
                Thread.sleep(5);
                reads = server.connections().stream().flatMap(one -> one.reads().stream()).toList();
            }
            assertEquals(List.of(new ReadPosition("t", 0, 3)), reads);
            assertEquals(0, recorder.exchanges());
        }
    }

    @Test
    void 처리_못_하는_요청은_응답_없이_끊고_서버는_유지() throws IOException {
        List<byte[]> bad = List.of(
                frame(9999, 0, 1),                          // 없는 종류
                frame(3, 14, 1),                            // 없는 버전
                frame(3, 1, 1, new byte[] {0, 0, 0, 5}),    // 모자란 본문
                new byte[] {-1, -1, -1, -1},                // 음수 길이
                new byte[] {0, 0, 0, 0},                    // 빈 요청
                "GET / HTTP/1.1\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        for (byte[] bytes : bad) {
            try (Socket socket = connect()) {
                socket.getOutputStream().write(bytes);
                int read;
                try {
                    read = socket.getInputStream().read();
                } catch (IOException reset) {
                    read = -1;
                }
                assertEquals(-1, read);
            }
        }
        try (Socket socket = connect()) {
            socket.getOutputStream().write(frame(18, 0, 3));
            assertEquals(3, readCorrelationId(new DataInputStream(socket.getInputStream())));
        }
    }

    @Test
    void 요청과_접속_종료_기록() throws Exception {
        try (Socket socket = connect()) {
            socket.getOutputStream().write(frame(18, 0, 1));
            readCorrelationId(new DataInputStream(socket.getInputStream()));
        }
        List<Event> events = List.of();
        while (events.size() < 3) {
            events = recorder.after(0, 100);
        }
        assertTrue(events.get(0) instanceof Event.Opened);
        assertTrue(events.get(1) instanceof Event.Exchange exchange && exchange.head().api().equals("ApiVersions")
                && exchange.head().client().equals("t") && exchange.problem() == null);
        assertTrue(events.get(2) instanceof Event.Closed closed && closed.reason() == null);
    }

    @Test
    void 화면_스트림과_바이트_조회() throws Exception {
        try (Socket socket = connect();
             DashboardServer dashboard = new DashboardServer("127.0.0.1", 0, broker, server::connections, recorder);
             HttpClient http = HttpClient.newHttpClient()) {
            socket.getOutputStream().write(frame(18, 0, 1));
            readCorrelationId(new DataInputStream(socket.getInputStream()));
            URI base = URI.create("http://127.0.0.1:" + dashboard.port());

            StringBuilder seen = new StringBuilder();
            var stream = http.send(HttpRequest.newBuilder(base.resolve("/api/stream")).build(),
                    HttpResponse.BodyHandlers.ofInputStream());
            try (BufferedReader lines = new BufferedReader(new InputStreamReader(stream.body(),
                    StandardCharsets.UTF_8))) {
                while (seen.indexOf("\"api\":\"ApiVersions\"") < 0) {
                    seen.append(lines.readLine());
                }
            }
            assertTrue(seen.indexOf("event: broker") < seen.indexOf("event: state"));

            var wire = http.send(HttpRequest.newBuilder(base.resolve("/api/exchange/2")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, wire.statusCode());
            assertTrue(wire.body().contains("\"name\":\"CorrelationId\""), wire.body());
            for (String missing : List.of("/api/exchange/999", "/api/exchange/x", "/%2e%2e/aquakafka/Main.class")) {
                assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + missing)).build(),
                        HttpResponse.BodyHandlers.discarding()).statusCode(), missing);
            }
        }
    }
}
