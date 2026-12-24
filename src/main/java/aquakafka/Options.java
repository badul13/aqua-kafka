package aquakafka;

import aquakafka.broker.Node;
import aquakafka.cluster.ClusterConfig;
import aquakafka.cluster.ReplicationConfig;
import aquakafka.cluster.TopicNames;
import aquakafka.group.GroupConfig;
import aquakafka.protocol.Uuids;
import aquakafka.raft.QuorumTiming;
import aquakafka.raft.Voter;
import aquakafka.storage.LogConfig;

import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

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

    /** @throws Invalid 모르는 옵션·잘못된 값 */
    static Options parse(String... args) {
        Options options = new Options();
        Iterator<String> words = List.of(args).iterator();
        while (words.hasNext()) {
            String name = words.next();
            switch (name) {
                case "--help", "-h" -> options.help = true;
                case "--no-dashboard" -> options.dashboard = false;
                case "--port" -> options.port = number(name, value(name, words), 0, 65535);
                case "--bind" -> options.bind = value(name, words);
                case "--advertised-host" -> options.advertisedHost = value(name, words);
                case "--node-id" -> options.nodeId = number(name, value(name, words), 0, Integer.MAX_VALUE);
                case "--controller-quorum-voters" -> options.voters = voters(name, value(name, words));
                case "--cluster-id" -> options.clusterId = value(name, words);
                case "--broker-session-timeout-ms" ->
                        options.sessionTimeout = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--broker-heartbeat-interval-ms" ->
                        options.heartbeatInterval = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--leader-imbalance-check-interval-seconds" ->
                        options.balanceSeconds = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--log-dir" -> options.logDir = path(name, value(name, words));
                case "--num-partitions" -> options.numPartitions = number(name, value(name, words), 1, 10_000);
                case "--default-replication-factor" ->
                        options.defaultReplicas = number(name, value(name, words), 1, Short.MAX_VALUE);
                case "--offsets-topic-replication-factor" ->
                        options.offsetsReplicas = number(name, value(name, words), 1, Short.MAX_VALUE);
                case "--min-insync-replicas" ->
                        options.minIsr = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--replica-lag-time-max-ms" -> options.lagTimeMax =
                        number(name, value(name, words), ReplicationConfig.FETCH_WAIT, Integer.MAX_VALUE);
                case "--auto-create-topics-enable" -> options.autoCreateTopics = bool(name, value(name, words));
                case "--log-segment-bytes" ->
                        options.segmentBytes = number(name, value(name, words), MIN_SEGMENT_BYTES, Integer.MAX_VALUE);
                case "--log-roll-ms" -> options.rollMillis = longNumber(name, value(name, words), 1);
                case "--log-retention-bytes" -> options.retentionBytes = longNumber(name, value(name, words), -1);
                case "--log-retention-ms" -> options.retentionMillis = retentionMillis(name, value(name, words));
                case "--log-retention-check-interval-ms" ->
                        options.retentionCheckMillis = longNumber(name, value(name, words), 1);
                case "--offsets-topic-num-partitions" ->
                        options.offsetsPartitions = number(name, value(name, words), 1, 10_000);
                case "--offsets-retention-minutes" ->
                        options.offsetsRetentionMinutes = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--offsets-retention-check-interval-ms" ->
                        options.offsetsCheckMillis = longNumber(name, value(name, words), 1);
                case "--group-initial-rebalance-delay-ms" ->
                        options.initialRebalanceDelay = number(name, value(name, words), 0, Integer.MAX_VALUE);
                case "--group-min-session-timeout-ms" ->
                        options.minSessionTimeout = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--group-max-session-timeout-ms" ->
                        options.maxSessionTimeout = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--group-max-size" ->
                        options.maxGroupSize = number(name, value(name, words), 1, Integer.MAX_VALUE);
                case "--topic" -> options.topic(value(name, words));
                case "--dashboard-port" -> options.dashboardPort = number(name, value(name, words), 0, 65535);
                case "--dashboard-bind" -> options.dashboardBind = value(name, words);
                default -> throw new Invalid("모르는 옵션: " + name);
            }
        }
        options.fillFromVoters();
        if (options.advertisedHost == null) {
            if (options.bind.equals("0.0.0.0") || options.bind.equals("::")) {
                // "모든 주소"는 클라이언트가 접속할 수 있는 주소가 아님
                throw new Invalid("--bind " + options.bind + " 사용 시 --advertised-host 필요 (클라이언트가 접속할 주소)");
            }
            options.advertisedHost = options.bind;
        }
        if (options.maxSessionTimeout < options.minSessionTimeout) {
            throw new Invalid("--group-max-session-timeout-ms 값은 --group-min-session-timeout-ms 이상");
        }
        if (options.sessionTimeout <= options.heartbeatInterval) {
            throw new Invalid("--broker-session-timeout-ms 값은 --broker-heartbeat-interval-ms 보다 커야 함");
        }
        return options;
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

    private void topic(String text) {
        int colon = text.lastIndexOf(':');
        String name = colon < 0 ? text : text.substring(0, colon);
        int partitions = colon < 0 ? -1 : number("--topic", text.substring(colon + 1), 1, 10_000);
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
                LogConfig.DEFAULT.indexIntervalBytes());
        return new Node.Config(logDir, clusterId, advertisedHost, port, autoCreateTopics, cluster, log, groupConfig());
    }

    GroupConfig groupConfig() {
        return new GroupConfig(offsetsPartitions, initialRebalanceDelay, minSessionTimeout, maxSessionTimeout,
                maxGroupSize, TimeUnit.MINUTES.toMillis(offsetsRetentionMinutes), offsetsCheckMillis);
    }

    /** 번호순 - 브로커마다 다른 순서로 적어도 같은 클러스터 */
    private static List<Voter> voters(String name, String text) {
        try {
            List<Voter> voters = Arrays.stream(text.split(",")).map(Voter::parse)
                    .sorted(Comparator.comparingInt(Voter::id)).toList();
            if (voters.stream().map(Voter::id).distinct().count() == voters.size()) {
                return voters;
            }
        } catch (IllegalArgumentException e) {
            // 아래에서 같은 문구로
        }
        throw new Invalid(name + " 모양은 번호@주소:포트,번호@주소:포트: " + text);
    }

    private static String value(String name, Iterator<String> words) {
        if (!words.hasNext()) {
            throw new Invalid(name + " 값 없음");
        }
        return words.next();
    }

    private static int number(String name, String text, int min, int max) {
        return (int) number(name, text, min, (long) max);
    }

    private static long longNumber(String name, String text, long min) {
        return number(name, text, min, Long.MAX_VALUE);
    }

    private static long number(String name, String text, long min, long max) {
        try {
            long number = Long.parseLong(text);
            if (number >= min && number <= max) {
                return number;
            }
        } catch (NumberFormatException e) {
            // 아래에서 같은 문구로
        }
        throw new Invalid(name + " 범위 " + min + "~" + max + ": " + text);
    }

    /** -1 은 무제한, 0 은 Kafka 도 거절 */
    private static long retentionMillis(String name, String text) {
        long millis = longNumber(name, text, -1);
        if (millis == 0) {
            throw new Invalid(name + " 값은 -1 또는 1 이상: " + text);
        }
        return millis;
    }

    private static Path path(String name, String text) {
        try {
            return Path.of(text);
        } catch (InvalidPathException e) {
            throw new Invalid(name + " 경로 오류: " + text);
        }
    }

    private static boolean bool(String name, String text) {
        return switch (text) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new Invalid(name + " 값은 true 또는 false: " + text);
        };
    }
}
