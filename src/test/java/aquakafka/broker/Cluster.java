package aquakafka.broker;

import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.group.GroupConfig;
import aquakafka.network.SocketServer;
import aquakafka.observe.Recorder;
import aquakafka.protocol.Api;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.raft.QuorumTiming;
import aquakafka.raft.Voter;
import aquakafka.storage.LogConfig;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

/** 시험용 브로커 여러 대 - 진짜 소켓으로 연결, 시간 기준만 짧게 */
final class Cluster implements AutoCloseable {

    static final QuorumTiming TIMING = new QuorumTiming(200, 600, 600);
    static final int SESSION = 800;
    private static final int HEARTBEAT = 100;

    private record Running(Node node, SocketServer sockets) {
    }

    private final Path data;
    private final List<Voter> voters = new ArrayList<>();
    private final Map<Integer, Running> running = new TreeMap<>();
    /** 다음에 켜는 브로커부터 - 뒤처진 사본은 바로 제외되지 않게 길게 */
    ReplicationConfig replication = replication(1, 10_000);
    LogConfig log = LogConfig.DEFAULT;

    static ReplicationConfig replication(int minIsr, int lagTimeMax) {
        return new ReplicationConfig(1, 3, minIsr, lagTimeMax, 100, 50);
    }

    Cluster(Path data, int size) throws IOException {
        this.data = data;
        List<ServerSocket> reserved = new ArrayList<>();
        for (int id = 1; id <= size; id++) {
            ServerSocket socket = new ServerSocket(0);
            reserved.add(socket);
            voters.add(new Voter(id, "127.0.0.1", socket.getLocalPort()));
        }
        for (ServerSocket socket : reserved) {
            socket.close();
        }
    }

    /** 켜기만 - 참여할 때까지 기다리지 않음 */
    void start(int... ids) throws IOException {
        for (int id : ids) {
            Voter self = voters.get(id - 1);
            SocketServer sockets = new SocketServer(self.host(), self.port(), new Recorder());
            Node node = new Node(new Node.Config(data.resolve("node-" + id), "cluster", self.host(), self.port(), true,
                    new ClusterConfig(id, voters, TIMING, SESSION, HEARTBEAT, 1, replication), log,
                    new GroupConfig(3, 0, 1, 60_000, 10, 60_000, 60_000)));
            sockets.start(node.broker());
            node.start();
            running.put(id, new Running(node, sockets));
        }
    }

    /** 켜고 모두 참여할 때까지 */
    void startAll(int... ids) throws Exception {
        start(ids);
        for (int id : ids) {
            node(id).ready().join();
        }
        until(() -> running.values().stream().allMatch(one -> alive(one.node).size() == running.size()));
    }

    /** 나머지에게 알리고 끔 */
    void stop(int id) {
        Running one = running.remove(id);
        one.node.leave();
        one.sockets.close();
        one.node.close();
    }

    /** 아무 말 없이 꺼짐 */
    void crash(int id) {
        Running one = running.remove(id);
        one.sockets.close();
        one.node.close();
    }

    Node node(int id) {
        return running.get(id).node;
    }

    List<Integer> ids() {
        return List.copyOf(running.keySet());
    }

    /** 켜진 것으로 알려진 브로커들 */
    static List<Integer> alive(Node node) {
        return metadata(node).structs("Brokers").stream().map(broker -> broker.int32("NodeId")).toList();
    }

    static Struct metadata(Node node) {
        return send(node, Api.METADATA, 12, new Struct().set("Topics", null).set("AllowAutoTopicCreation", false)
                .set("IncludeTopicAuthorizedOperations", false).set("IncludeClusterAuthorizedOperations", false))
                .join();
    }

    static CompletableFuture<Struct> send(Node node, Api api, int version, Struct body) {
        return node.broker().handle(new RequestHeader(api, version, 1, "test"), body, "/127.0.0.1", reads -> { });
    }

    static CompletableFuture<Struct> create(Node node, String name, int partitions, int replicas) {
        return send(node, Api.CREATE_TOPICS, 7, new Struct().set("ValidateOnly", false).set("Topics", List.of(
                new Struct().set("Name", name).set("NumPartitions", partitions)
                        .set("ReplicationFactor", (short) replicas))));
    }

    static void until(BooleanSupplier condition) throws InterruptedException {
        while (!condition.getAsBoolean()) {
            Thread.sleep(5);
        }
    }

    @Override
    public void close() {
        ids().forEach(this::crash);
    }
}
