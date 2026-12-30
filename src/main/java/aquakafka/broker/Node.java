package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.ClusterImage;
import aquakafka.cluster.Controller;
import aquakafka.cluster.ControllerClient;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.raft.Quorum;
import aquakafka.replica.Replicas;
import aquakafka.storage.DataFolder;
import aquakafka.storage.LogConfig;
import aquakafka.storage.LogManager;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * 프로세스 하나 - 컨트롤러와 브로커를 겸함 (KafkaRaftServer, process.roles=broker,controller)
 * 만들기 → 포트의 요청을 broker 에 연결 → start → ready 부터 클라이언트에게 응답
 */
public final class Node implements AutoCloseable {

    /**
     * @param clusterId 이 클러스터여야 함 - null 이면 폴더에 적힌 대로, 새 폴더면 새로 만듦
     * @param host      클라이언트에게 알려 주는 주소
     * @param given     직접 정한 브로커 설정 - Kafka 의 설정 이름 → 값, 설정을 물으면 출처로 표시
     */
    public record Config(Path directory, String clusterId, String host, int port, boolean autoCreateTopics,
                         ClusterConfig cluster, LogConfig log, GroupConfig groups, Map<String, String> given) {
    }

    private final DataFolder folder;
    private final LogManager logs;
    private final PartitionLog metadata;
    private final Controller controller;
    private final ControllerClient heartbeats;
    private final ControllerClient requests;
    private final ControllerClient isrChanges;
    private final Replicas replicas;
    private final Topics topics;
    private final Broker broker;
    private final Lifecycle lifecycle;

    /** @throws IOException 데이터 폴더를 못 쓰거나 다른 브로커의 폴더 */
    public Node(Config config) throws IOException {
        ClusterConfig cluster = config.cluster;
        folder = DataFolder.open(config.directory, cluster.nodeId(), config.clusterId);
        try {
            logs = new LogManager(folder.directory(), config.log);
            Path directory = folder.directory().resolve(Quorum.TOPIC + "-0");
            metadata = logs.openMetadata(directory);
            controller = new Controller(cluster, folder, metadata, directory, this::publish);
        } catch (IOException | RuntimeException e) {
            folder.close();
            throw e;
        }
        heartbeats = new ControllerClient(cluster, controller, "heartbeat");
        requests = new ControllerClient(cluster, controller, "forwarding");
        isrChanges = new ControllerClient(cluster, controller, "isr");
        Broker.Config own = new Broker.Config(cluster.nodeId(), folder.clusterId(), config.host, config.port,
                config.autoCreateTopics, cluster.replication().offsetsReplicas(), config.given);
        lifecycle = new Lifecycle(cluster, own, folder.directoryId(), heartbeats);
        replicas = new Replicas(cluster, lifecycle::epoch, isrChanges);
        topics = new Topics(cluster.nodeId(), config.log, logs, replicas);
        broker = new Broker(own, topics, controller, requests, lifecycle, config.groups);
    }

    public void start() {
        controller.start();
        lifecycle.start();
    }

    /** 클러스터에 참여해 클라이언트의 요청을 받을 수 있으면 끝남 */
    public CompletableFuture<Void> ready() {
        return lifecycle.ready();
    }

    public Broker broker() {
        return broker;
    }

    /** 지금 일하는 컨트롤러 - 모르면 -1 */
    int controller() {
        return controller.leader();
    }

    public Topics topics() {
        return topics;
    }

    private void publish(ClusterImage image, long offset) {
        if (lifecycle.joined(image)) {
            broker.update(image);
            lifecycle.published(image, offset);
        }
    }

    /**
     * 기동 옵션 --topic - 규칙은 요청으로 만들 때와 같음
     *
     * @param partitions -1 이면 기본 개수
     * @throws IllegalArgumentException 거절 사유
     */
    public void createTopic(String name, int partitions) {
        Struct result = broker.handle(new RequestHeader(Api.CREATE_TOPICS, Api.CREATE_TOPICS.maxVersion(), 0, ""),
                new Struct().set(VALIDATE_ONLY, false).set(TOPICS, List.of(new Struct().set(NAME, name)
                        .set(NUM_PARTITIONS, partitions).set(REPLICATION_FACTOR, (short) -1))), "/127.0.0.1",
                positions -> { }).join().structs(TOPICS).getFirst();
        int error = result.int16(ERROR_CODE);
        if (error != 0 && error != ErrorCode.TOPIC_ALREADY_EXISTS.code()) {
            throw new IllegalArgumentException(result.string(ERROR_MESSAGE));
        }
    }

    /** 클러스터에서 빠짐 - 포트를 닫기 전에, 다른 브로커가 이 기록을 읽어 가야 확정됨 */
    public void leave() {
        lifecycle.leave();
        controller.leave();
    }

    /** leave 없이 닫으면 나머지에게는 갑자기 꺼진 것으로 보임 */
    @Override
    public void close() {
        lifecycle.close();
        controller.close();
        heartbeats.close();
        requests.close();
        replicas.close();
        isrChanges.close();
        broker.close();
        try {
            metadata.close();
        } catch (IOException e) {
            System.err.println("[aqua-kafka] 메타데이터 로그 닫기 실패: " + e);
        }
        logs.close();
        try {
            folder.close();
        } catch (IOException e) {
            System.err.println("[aqua-kafka] 데이터 폴더 닫기 실패: " + e);
        }
    }
}
