package aquakafka;

import aquakafka.broker.Broker;
import aquakafka.broker.Topics;
import aquakafka.network.SocketServer;
import aquakafka.observe.DashboardServer;
import aquakafka.observe.Recorder;

import java.io.IOException;

public final class Main {

    private static final String USAGE = """
            사용법: aqua-kafka [옵션]

              --port <번호>              브로커 포트 (기본 9092)
              --bind <주소>              리슨 주소 (기본 127.0.0.1)
              --advertised-host <주소>   클라이언트에게 알리는 접속 주소 (기본 --bind 와 같음)
              --topic <이름>[:파티션 수]  기동하면서 만들 토픽, 여러 번 가능
              --num-partitions <수>      개수를 정하지 않은 토픽의 파티션 수 (기본 1)
              --auto-create-topics-enable true|false  없는 토픽을 물으면 자동 생성 (기본 true)
              --node-id <번호>           브로커 번호 (기본 1)
              --dashboard-port <번호>    대시보드 포트 (기본 8080)
              --dashboard-bind <주소>    대시보드 리슨 주소 (기본 127.0.0.1)
              --no-dashboard             대시보드 없이 실행
              --help, -h                 이 도움말
            """;

    public static void main(String[] args) {
        Options options;
        Topics topics;
        try {
            options = Options.parse(args);
            topics = options.createTopics();
        } catch (Options.Invalid e) {
            fail(e.getMessage());
            return;
        }
        if (options.help) {
            System.out.print(USAGE);
            return;
        }

        Recorder recorder = new Recorder();
        SocketServer sockets;
        try {
            sockets = new SocketServer(options.bind, options.port, recorder);
        } catch (IOException | RuntimeException e) {
            fail(options.bind + ":" + options.port + " 열기 실패: " + e.getMessage());
            return;
        }
        Broker broker = new Broker(options.brokerConfig(sockets.port()), topics);
        sockets.start(broker);
        System.out.printf("[aqua-kafka] 브로커 %d · %s:%d · 클라이언트에게 알리는 주소 %s:%d%n", options.nodeId,
                options.bind, sockets.port(), options.advertisedHost, sockets.port());
        topics.all().forEach(topic -> System.out.printf("[aqua-kafka] 토픽 %s · 파티션 %d개%n",
                topic.name(), topic.partitions().size()));

        DashboardServer dashboard = options.dashboard ? openDashboard(options, broker, sockets, recorder) : null;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (dashboard != null) {
                dashboard.close();
            }
            sockets.close();
        }));
    }

    /** 실패해도 브로커는 유지 - 경고만 */
    private static DashboardServer openDashboard(Options options, Broker broker, SocketServer sockets,
                                                 Recorder recorder) {
        try {
            DashboardServer dashboard =
                    new DashboardServer(options.dashboardBind, options.dashboardPort, broker, sockets::connections,
                            recorder);
            System.out.printf("[aqua-kafka] 대시보드 http://%s:%d%n", options.dashboardBind, dashboard.port());
            return dashboard;
        } catch (IOException e) {
            System.err.printf("[aqua-kafka] 대시보드 포트 %d 열기 실패 (브로커는 계속 실행): %s%n",
                    options.dashboardPort, e.getMessage());
            return null;
        }
    }

    private static void fail(String message) {
        System.err.println("[aqua-kafka] " + message);
        System.exit(1);
    }
}
