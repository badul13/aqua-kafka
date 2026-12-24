package aquakafka.observe;

import aquakafka.broker.Broker;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * 대시보드 HTTP 서버 - 정적 파일 + 사건 스트림(SSE) + 고른 요청의 바이트
 * /api/stream - broker 한 번, state 는 바뀔 때만, events 는 생기는 대로
 * /api/exchange/번호 - 요청 하나의 바이트와 필드
 */
public final class DashboardServer implements AutoCloseable {

    /** 사건 묶음 전송 주기 */
    private static final long TICK_MILLIS = 100;
    /** 무전송 한도 - 넘으면 주석 줄로 닫힌 탭 감지 */
    private static final long HEARTBEAT_MILLIS = 1000;

    /** 빌드 시 dashboard/dist 복사 위치(클래스패스) */
    private static final String STATIC_ROOT = "dashboard";

    private static final Map<String, String> CONTENT_TYPES = Map.of(
            "html", "text/html; charset=utf-8",
            "js", "text/javascript; charset=utf-8",
            "css", "text/css; charset=utf-8",
            "json", "application/json; charset=utf-8",
            "svg", "image/svg+xml",
            "woff2", "font/woff2");

    private static final String NOT_BUILT = """
            <!doctype html><html lang="ko"><meta charset="utf-8"><title>aqua-kafka</title>
            <body style="font: 14px/1.7 monospace; margin: 3rem">
            <p>대시보드 미빌드 · Node 설치 후 다시 빌드</p>
            <pre>./gradlew build</pre>
            </body></html>
            """;

    private final Broker broker;
    private final Supplier<List<ConnectionInfo>> connections;
    private final Recorder recorder;
    private final long startedAt = System.currentTimeMillis();
    private final HttpServer http;
    /** 가상 스레드 - 탭마다 스레드 장기 점유 */
    private final ExecutorService handlers = Executors.newVirtualThreadPerTaskExecutor();
    private volatile boolean running = true;

    /** @param connections 지금 열린 접속 - 상태를 보낼 때마다 호출 */
    public DashboardServer(String bind, int port, Broker broker, Supplier<List<ConnectionInfo>> connections,
                           Recorder recorder) throws IOException {
        this.broker = broker;
        this.connections = connections;
        this.recorder = recorder;
        http = HttpServer.create(new InetSocketAddress(bind, port), 0);
        http.setExecutor(handlers);
        http.createContext("/api/stream", this::stream);
        http.createContext("/api/exchange/", this::exchange);
        http.createContext("/", this::file);
        http.start();
    }

    public int port() {
        return http.getAddress().getPort();
    }

    @Override
    public void close() {
        running = false;
        http.stop(0);
        handlers.shutdownNow();
    }

    private void stream(HttpExchange request) throws IOException {
        request.getResponseHeaders().add("Content-Type", "text/event-stream; charset=utf-8");
        request.getResponseHeaders().add("Cache-Control", "no-cache");
        // 0 - 길이를 정하지 않고 계속 전송
        request.sendResponseHeaders(200, 0);
        try (OutputStream body = request.getResponseBody()) {
            send(body, "broker", DashboardJson.broker(broker, startedAt));
            long seq = 0;
            String lastState = "";
            long lastWrite = System.currentTimeMillis();
            while (running) {
                List<Event> events = recorder.after(seq, TICK_MILLIS);
                String state = DashboardJson.state(broker, connections.get(), recorder.exchanges());
                boolean changed = !state.equals(lastState);
                if (changed) {
                    send(body, "state", state);
                    lastState = state;
                }
                if (!events.isEmpty()) {
                    seq = events.getLast().seq();
                    send(body, "events", DashboardJson.events(events));
                }
                long now = System.currentTimeMillis();
                if (!changed && events.isEmpty()) {
                    if (now - lastWrite < HEARTBEAT_MILLIS) {
                        continue;
                    }
                    body.write(":\n\n".getBytes(StandardCharsets.US_ASCII));
                }
                body.flush();
                lastWrite = now;
                if (!events.isEmpty()) {
                    // 몰릴 때 한 건씩 보내지 않게
                    Thread.sleep(TICK_MILLIS);
                }
            }
        } catch (IOException closed) {
            // 탭 닫기·새로고침
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** JSON 에 줄바꿈 없음 - data 한 줄, 끝의 빈 줄이 한 건의 끝 */
    private static void send(OutputStream body, String type, String json) throws IOException {
        body.write(("event: " + type + "\ndata: " + json + "\n\n").getBytes(StandardCharsets.UTF_8));
    }

    private void exchange(HttpExchange request) throws IOException {
        String path = request.getRequestURI().getPath();
        String id = path.substring(path.lastIndexOf('/') + 1);
        Optional<Event.Exchange> exchange = id.matches("\\d{1,18}") ? recorder.exchange(Long.parseLong(id))
                : Optional.empty();
        reply(request, exchange.isPresent() ? 200 : 404, "json",
                exchange.map(DashboardJson::wire).orElse("{}").getBytes(StandardCharsets.UTF_8));
    }

    private void file(HttpExchange request) throws IOException {
        String path = request.getRequestURI().getPath();
        if (path.endsWith("/")) {
            path += "index.html";
        }
        // ".." 차단 - 화면 파일 밖 접근 방지
        Optional<byte[]> content = path.contains("..") ? Optional.empty() : read(STATIC_ROOT + path);
        if (content.isPresent()) {
            String extension = path.substring(path.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT);
            reply(request, 200, extension, content.get());
        } else if (path.equals("/index.html")) {
            reply(request, 503, "html", NOT_BUILT.getBytes(StandardCharsets.UTF_8));
        } else {
            reply(request, 404, "html", "404".getBytes(StandardCharsets.UTF_8));
        }
    }

    private static Optional<byte[]> read(String resource) throws IOException {
        try (InputStream in = DashboardServer.class.getClassLoader().getResourceAsStream(resource)) {
            return in == null ? Optional.empty() : Optional.of(in.readAllBytes());
        }
    }

    private static void reply(HttpExchange request, int status, String extension, byte[] content) throws IOException {
        request.getResponseHeaders().add("Content-Type",
                CONTENT_TYPES.getOrDefault(extension, "application/octet-stream"));
        request.sendResponseHeaders(status, content.length);
        try (OutputStream body = request.getResponseBody()) {
            body.write(content);
        }
    }
}
