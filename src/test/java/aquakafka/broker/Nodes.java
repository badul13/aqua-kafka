package aquakafka.broker;

import aquakafka.cluster.ClusterConfig;
import aquakafka.group.GroupConfig;
import aquakafka.storage.LogConfig;

import java.io.IOException;
import java.nio.file.Path;

/** 시험용 브로커 한 대 - 포트 없이 broker() 로 바로 요청 */
public final class Nodes {

    private Nodes() {
    }

    /** 요청을 받을 수 있는 상태로 */
    public static Node start(Path data, int defaultPartitions, boolean autoCreate, LogConfig log, GroupConfig groups)
            throws IOException {
        Node node = create(data, 9092, defaultPartitions, autoCreate, log, groups);
        node.start();
        node.ready().join();
        return node;
    }

    public static Node create(Path data, int port, int defaultPartitions, boolean autoCreate, LogConfig log,
                              GroupConfig groups) throws IOException {
        return new Node(new Node.Config(data, null, "127.0.0.1", port, autoCreate,
                ClusterConfig.standalone(1, "127.0.0.1", port, defaultPartitions), log, groups));
    }
}
