package aquakafka;

import static java.util.Map.entry;

import aquakafka.broker.Node;
import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.cluster.TopicNames;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Uuids;
import aquakafka.raft.QuorumTiming;
import aquakafka.raft.Voter;
import aquakafka.storage.FlushConfig;
import aquakafka.storage.LogConfig;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/** 명령줄 옵션 - Kafka 에도 있는 설정은 같은 이름에서 '.' 만 '-' 로 */
final class Options {

    static final class Invalid extends RuntimeException {
        Invalid(String message) {
            super(message);
        }
    }

    /** Kafka 가 받는 가장 작은 값 */
    private static final int MIN_SEGMENT_BYTES = 1024 * 1024;

    private static final int DEFAULT_PORT = 9092;
    private static final int MAX_PORT = 65535;
    private static final int MAX_PARTITIONS = 10_000;
    /** offsets.topic.replication.factor 의 Kafka 기본값 */
    private static final int MAX_OFFSETS_REPLICAS = 3;

    /** 안 정하면 voters 에 적힌 자기 포트 */
    int port = -1;
    /** 루프백 - 방화벽 팝업 회피, 다른 컴퓨터에서 붙을 때만 0.0.0.0 */
    String bind = "127.0.0.1";
    /** 안 정하면 voters 에 적힌 자기 주소, 한 대면 bind 주소 그대로 */
    String advertisedHost;
    int nodeId = 1;
    /** 자신을 포함한 브로커 전부 - 비어 있으면 한 대 */
    List<Voter> voters = List.of();
    /** 안 정하면 voters 에서 만듦 - 브로커마다 같은 값이 나오게, 한 대면 처음 켤 때 무작위로 */
    String clusterId;
    int sessionTimeout = ClusterConfig.SESSION_TIMEOUT;
    int heartbeatInterval = ClusterConfig.HEARTBEAT_INTERVAL;
    long balanceSeconds = TimeUnit.MILLISECONDS.toSeconds(ClusterConfig.BALANCE_INTERVAL);
    Path logDir = Path.of("data");
    int numPartitions = 1;
    int defaultReplicas = ReplicationConfig.DEFAULT.defaultReplicas();
    /** 안 정하면 브로커 수만큼, 많아도 셋 */
    int offsetsReplicas = -1;
    int minIsr = ReplicationConfig.DEFAULT.minIsr();
    int lagTimeMax = ReplicationConfig.DEFAULT.lagTimeMax();
    boolean autoCreateTopics = true;
    int segmentBytes = LogConfig.DEFAULT.segmentBytes();
    long rollMillis = LogConfig.DEFAULT.rollMillis();
    long retentionBytes = LogConfig.DEFAULT.retentionBytes();
    long retentionMillis = LogConfig.DEFAULT.retentionMillis();
    long retentionCheckMillis = LogConfig.DEFAULT.retentionCheckMillis();
    long flushMessages = FlushConfig.DEFAULT.messages();
    /** 안 정하면 확인 간격과 같게 */
    long flushMillis = -1;
    long flushCheckMillis = FlushConfig.DEFAULT.checkMillis();
    int offsetsPartitions = GroupConfig.DEFAULT.offsetsPartitions();
    long offsetsRetentionMinutes = TimeUnit.MILLISECONDS.toMinutes(GroupConfig.DEFAULT.offsetsRetention());
    long offsetsCheckMillis = GroupConfig.DEFAULT.offsetsCheck();
    int initialRebalanceDelay = GroupConfig.DEFAULT.initialDelay();
    int minSessionTimeout = GroupConfig.DEFAULT.minSessionTimeout();
    int maxSessionTimeout = GroupConfig.DEFAULT.maxSessionTimeout();
    int maxGroupSize = GroupConfig.DEFAULT.maxSize();
    int dashboardPort = 8080;
    String dashboardBind = "127.0.0.1";
    boolean dashboard = true;
    boolean help;
    /** 기동하면서 만들 토픽 - 이름 → 파티션 수, -1 이면 기본 개수 */
    final Map<String, Integer> topics = new LinkedHashMap<>();
    /** 직접 정한 옵션 - Kafka 의 설정 이름 → 값 */
    private final Map<String, String> given = new HashMap<>();

    private static final Map<String, BiConsumer<Options, OptionValue>> SETTERS = Map.ofEntries(
            entry("--port", (options, value) -> options.port = value.number(0, MAX_PORT)),
            entry("--bind", (options, value) -> options.bind = value.text()),
            entry("--advertised-host", (options, value) -> options.advertisedHost = value.text()),
            entry("--node-id", (options, value) -> options.nodeId = value.atLeast(0)),
            entry("--controller-quorum-voters", (options, value) -> options.voters = value.voters()),
            entry("--cluster-id", (options, value) -> options.clusterId = value.text()),
            entry("--broker-session-timeout-ms", (options, value) -> options.sessionTimeout = value.atLeast(1)),
            entry("--broker-heartbeat-interval-ms", (options, value) -> options.heartbeatInterval = value.atLeast(1)),
            entry("--leader-imbalance-check-interval-seconds", (options, value) ->
                    options.balanceSeconds = value.atLeast(1)),
            entry("--topic", Options::addTopic),
            entry("--num-partitions", (options, value) -> options.numPartitions = value.number(1, MAX_PARTITIONS)),
            entry("--auto-create-topics-enable", (options, value) -> options.autoCreateTopics = value.bool()),
            entry("--default-replication-factor", (options, value) ->
                    options.defaultReplicas = value.number(1, Short.MAX_VALUE)),
            entry("--min-insync-replicas", (options, value) -> options.minIsr = value.atLeast(1)),
            entry("--replica-lag-time-max-ms", (options, value) ->
                    options.lagTimeMax = value.atLeast(ReplicationConfig.FETCH_WAIT)),
            entry("--log-dir", (options, value) -> options.logDir = value.path()),
            entry("--log-segment-bytes", (options, value) -> options.segmentBytes = value.atLeast(MIN_SEGMENT_BYTES)),
            entry("--log-roll-ms", (options, value) -> options.rollMillis = value.longAtLeast(1)),
            entry("--log-retention-bytes", (options, value) -> options.retentionBytes = value.longAtLeast(-1)),
            entry("--log-retention-ms", (options, value) -> options.retentionMillis = value.retentionMillis()),
            entry("--log-retention-check-interval-ms", (options, value) ->
                    options.retentionCheckMillis = value.longAtLeast(1)),
            entry("--log-flush-interval-messages", (options, value) -> options.flushMessages = value.longAtLeast(1)),
            entry("--log-flush-interval-ms", (options, value) -> options.flushMillis = value.longAtLeast(0)),
            entry("--log-flush-scheduler-interval-ms", (options, value) ->
                    options.flushCheckMillis = value.longAtLeast(1)),
            entry("--offsets-topic-num-partitions", (options, value) ->
                    options.offsetsPartitions = value.number(1, MAX_PARTITIONS)),
            entry("--offsets-topic-replication-factor", (options, value) ->
                    options.offsetsReplicas = value.number(1, Short.MAX_VALUE)),
            entry("--offsets-retention-minutes", (options, value) ->
                    options.offsetsRetentionMinutes = value.atLeast(1)),
            entry("--offsets-retention-check-interval-ms", (options, value) ->
                    options.offsetsCheckMillis = value.longAtLeast(1)),
            entry("--group-initial-rebalance-delay-ms", (options, value) ->
                    options.initialRebalanceDelay = value.atLeast(0)),
            entry("--group-min-session-timeout-ms", (options, value) -> options.minSessionTimeout = value.atLeast(1)),
            entry("--group-max-session-timeout-ms", (options, value) -> options.maxSessionTimeout = value.atLeast(1)),
            entry("--group-max-size", (options, value) -> options.maxGroupSize = value.atLeast(1)),
            entry("--dashboard-port", (options, value) -> options.dashboardPort = value.number(0, MAX_PORT)),
            entry("--dashboard-bind", (options, value) -> options.dashboardBind = value.text()));

    /** @throws Invalid 모르는 옵션·잘못된 값 */
    static Options parse(String... args) {
        Options options = new Options();
        Iterator<String> words = List.of(args).iterator();
        while (words.hasNext()) {
            String name = words.next();
            switch (name) {
                case "--help", "-h" -> options.help = true;
                case "--no-dashboard" -> options.dashboard = false;
                default -> options.set(name, words);
            }
        }
        options.fillFromVoters();
        options.fillAdvertisedHost();
        options.checkTimeouts();
        return options;
    }

    private void set(String name, Iterator<String> words) {
        if (!SETTERS.containsKey(name)) {
            throw new Invalid("모르는 옵션: " + name);
        }
        if (!words.hasNext()) {
            throw new Invalid(name + " 값 없음");
        }
        OptionValue value = new OptionValue(name, words.next());
        SETTERS.get(name).accept(this, value);
        given.put(name.substring("--".length()).replace('-', '.'), value.text());
    }

    private void fillFromVoters() {
        if (offsetsReplicas < 0) {
            offsetsReplicas = Math.clamp(voters.size(), 1, MAX_OFFSETS_REPLICAS);
        }
        if (!voters.isEmpty()) {
            Voter self = voters.stream().filter(voter -> voter.id() == nodeId).findFirst().orElseThrow(() ->
                    new Invalid("--controller-quorum-voters 에 --node-id " + nodeId + " 없음"));
            port = port < 0 ? self.port() : port;
            advertisedHost = advertisedHost == null ? self.host() : advertisedHost;
            clusterId = clusterId == null ? Uuids.text(UUID.nameUUIDFromBytes(
                    voters.toString().getBytes(StandardCharsets.UTF_8))) : clusterId;
        }
        port = port < 0 ? DEFAULT_PORT : port;
    }

    private void fillAdvertisedHost() {
        if (advertisedHost != null) {
            return;
        }
        if (bind.equals("0.0.0.0") || bind.equals("::")) {
            // "모든 주소"는 클라이언트가 접속할 수 있는 주소가 아님
            throw new Invalid("--bind " + bind + " 사용 시 --advertised-host 필요 (클라이언트가 접속할 주소)");
        }
        advertisedHost = bind;
    }

    private void checkTimeouts() {
        if (maxSessionTimeout < minSessionTimeout) {
            throw new Invalid("--group-max-session-timeout-ms 값은 --group-min-session-timeout-ms 이상");
        }
        if (sessionTimeout <= heartbeatInterval) {
            throw new Invalid("--broker-session-timeout-ms 값은 --broker-heartbeat-interval-ms 보다 커야 함");
        }
    }

    /** 이름:파티션 수 또는 이름만 */
    private void addTopic(OptionValue value) {
        String text = value.text();
        int colon = text.lastIndexOf(':');
        String name = colon < 0 ? text : text.substring(0, colon);
        int partitions = colon < 0 ? -1
                : new OptionValue(value.option(), text.substring(colon + 1)).number(1, MAX_PARTITIONS);
        if (TopicNames.problem(name).isPresent() || name.equals(TopicNames.CLUSTER_METADATA)) {
            throw new Invalid("--topic 에 쓸 수 없는 이름: " + name);
        }
        if (topics.putIfAbsent(name, partitions) != null) {
            throw new Invalid("--topic 중복: " + name);
        }
    }

    /** @param port 실제로 열린 포트 - --port 0 이면 OS 가 고른 번호 */
    Node.Config nodeConfig(int port) {
        ClusterConfig cluster = new ClusterConfig(nodeId, voters.isEmpty()
                ? List.of(new Voter(nodeId, advertisedHost, port)) : voters, QuorumTiming.DEFAULT, sessionTimeout,
                heartbeatInterval, TimeUnit.SECONDS.toMillis(balanceSeconds), numPartitions,
                new ReplicationConfig(defaultReplicas, offsetsReplicas, minIsr, lagTimeMax,
                        ReplicationConfig.FETCH_WAIT, ReplicationConfig.FETCH_BACKOFF));
        LogConfig log = new LogConfig(segmentBytes, rollMillis, retentionBytes, retentionMillis, retentionCheckMillis,
                LogConfig.DEFAULT.indexIntervalBytes(), flushConfig());
        return new Node.Config(logDir, clusterId, advertisedHost, port, autoCreateTopics, cluster, log, groupConfig(),
                Map.copyOf(given));
    }

    FlushConfig flushConfig() {
        return new FlushConfig(flushMessages, flushMillis < 0 ? flushCheckMillis : flushMillis, flushCheckMillis);
    }

    GroupConfig groupConfig() {
        return new GroupConfig(offsetsPartitions, initialRebalanceDelay, minSessionTimeout, maxSessionTimeout,
                maxGroupSize, TimeUnit.MINUTES.toMillis(offsetsRetentionMinutes), offsetsCheckMillis);
    }
}
