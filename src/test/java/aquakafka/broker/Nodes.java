package aquakafka.broker;

import aquakafka.cluster.ClusterConfig;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Api;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.storage.LogConfig;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static aquakafka.protocol.FieldNames.*;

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

    /** 저장된 그룹을 다 불러올 때까지 - 그동안의 그룹 요청은 "불러오는 중"으로 거절 */
    public static void awaitGroups(Node node) {
        while (node.broker().handle(new RequestHeader(Api.LIST_GROUPS, 5, 1, "test"), new Struct()
                .set(STATES_FILTER, List.of()).set(TYPES_FILTER, List.of()), "/127.0.0.1", reads -> { }).join()
                .int16(ERROR_CODE) != 0) {
            Thread.onSpinWait();
        }
    }

    public static Node create(Path data, int port, int defaultPartitions, boolean autoCreate, LogConfig log,
                              GroupConfig groups) throws IOException {
        return new Node(new Node.Config(data, null, "127.0.0.1", port, autoCreate,
                ClusterConfig.standalone(1, "127.0.0.1", port, defaultPartitions), log, groups, Map.of()));
    }
}
