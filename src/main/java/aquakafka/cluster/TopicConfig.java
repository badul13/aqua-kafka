package aquakafka.cluster;

import aquakafka.storage.LogConfig;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Stream;

/**
 * 토픽에 적용되는 설정 전부, 이름순 (LogConfig, ServerTopicConfigSynonyms)
 * 토픽에 정한 값이 없으면 브로커 설정, 그것도 없으면 기본값
 */
public enum TopicConfig {

    CLEANUP_POLICY("cleanup.policy", Type.LIST, "delete", "log.cleanup.policy"),
    COMPRESSION_GZIP_LEVEL("compression.gzip.level", Type.INT, -1, "compression.gzip.level"),
    COMPRESSION_LZ4_LEVEL("compression.lz4.level", Type.INT, 9, "compression.lz4.level"),
    COMPRESSION_TYPE("compression.type", Type.STRING, "producer", "compression.type"),
    COMPRESSION_ZSTD_LEVEL("compression.zstd.level", Type.INT, 3, "compression.zstd.level"),
    DELETE_RETENTION_MS("delete.retention.ms", Type.LONG, 86_400_000, "log.cleaner.delete.retention.ms"),
    FILE_DELETE_DELAY_MS("file.delete.delay.ms", Type.LONG, 60_000, "log.segment.delete.delay.ms"),
    FLUSH_MESSAGES("flush.messages", Type.LONG, LogConfig.DEFAULT.flush().messages(), "log.flush.interval.messages"),
    FLUSH_MS("flush.ms", Type.LONG, LogConfig.DEFAULT.flush().millis(), BrokerConfig.unset("log.flush.interval.ms"),
            BrokerConfig.preset("log.flush.scheduler.interval.ms", LogConfig.DEFAULT.flush().checkMillis())),
    FOLLOWER_REPLICATION_THROTTLED_REPLICAS("follower.replication.throttled.replicas", Type.LIST, ""),
    INDEX_INTERVAL_BYTES("index.interval.bytes", Type.INT, LogConfig.DEFAULT.indexIntervalBytes(),
            "log.index.interval.bytes"),
    LEADER_REPLICATION_THROTTLED_REPLICAS("leader.replication.throttled.replicas", Type.LIST, ""),
    LOCAL_RETENTION_BYTES("local.retention.bytes", Type.LONG, -2, "log.local.retention.bytes"),
    LOCAL_RETENTION_MS("local.retention.ms", Type.LONG, -2, "log.local.retention.ms"),
    MAX_COMPACTION_LAG_MS("max.compaction.lag.ms", Type.LONG, Long.MAX_VALUE, "log.cleaner.max.compaction.lag.ms"),
    MAX_MESSAGE_BYTES("max.message.bytes", Type.INT, 1024 * 1024 + 12, "message.max.bytes"),
    MESSAGE_TIMESTAMP_AFTER_MAX_MS("message.timestamp.after.max.ms", Type.LONG, 3_600_000,
            "log.message.timestamp.after.max.ms"),
    MESSAGE_TIMESTAMP_BEFORE_MAX_MS("message.timestamp.before.max.ms", Type.LONG, Long.MAX_VALUE,
            "log.message.timestamp.before.max.ms"),
    MESSAGE_TIMESTAMP_TYPE("message.timestamp.type", Type.STRING, "CreateTime", "log.message.timestamp.type"),
    MIN_CLEANABLE_DIRTY_RATIO("min.cleanable.dirty.ratio", Type.DOUBLE, 0.5, "log.cleaner.min.cleanable.ratio"),
    MIN_COMPACTION_LAG_MS("min.compaction.lag.ms", Type.LONG, 0, "log.cleaner.min.compaction.lag.ms"),
    MIN_INSYNC_REPLICAS("min.insync.replicas", Type.INT, ReplicationConfig.DEFAULT.minIsr(), "min.insync.replicas"),
    PREALLOCATE("preallocate", Type.BOOLEAN, false, "log.preallocate"),
    REMOTE_LOG_COPY_DISABLE("remote.log.copy.disable", Type.BOOLEAN, false),
    REMOTE_LOG_DELETE_ON_DISABLE("remote.log.delete.on.disable", Type.BOOLEAN, false),
    REMOTE_STORAGE_ENABLE("remote.storage.enable", Type.BOOLEAN, false),
    RETENTION_BYTES("retention.bytes", Type.LONG, LogConfig.DEFAULT.retentionBytes(), "log.retention.bytes"),
    RETENTION_MS("retention.ms", Type.LONG, LogConfig.DEFAULT.retentionMillis(),
            BrokerConfig.unset("log.retention.ms"), BrokerConfig.preset("log.retention.hours", 168)),
    SEGMENT_BYTES("segment.bytes", Type.INT, LogConfig.DEFAULT.segmentBytes(), "log.segment.bytes"),
    SEGMENT_INDEX_BYTES("segment.index.bytes", Type.INT, 10 * 1024 * 1024, "log.index.size.max.bytes"),
    SEGMENT_JITTER_MS("segment.jitter.ms", Type.LONG, 0, BrokerConfig.unset("log.roll.jitter.ms"),
            BrokerConfig.preset("log.roll.jitter.hours", 0)),
    SEGMENT_MS("segment.ms", Type.LONG, LogConfig.DEFAULT.rollMillis(), BrokerConfig.unset("log.roll.ms"),
            BrokerConfig.preset("log.roll.hours", 168)),
    UNCLEAN_LEADER_ELECTION_ENABLE("unclean.leader.election.enable", Type.BOOLEAN, false,
            "unclean.leader.election.enable");

    /** 값의 타입 - 번호는 응답의 ConfigType */
    public enum Type {
        BOOLEAN(1), STRING(2), INT(3), LONG(5), DOUBLE(6), LIST(7);

        private final byte code;

        Type(int code) {
            this.code = (byte) code;
        }

        public byte code() {
            return code;
        }

        /** 적용된 값의 표기 - +500 이나 0500 으로 적어도 500 */
        private String normalize(String text) {
            return switch (this) {
                case INT, LONG -> String.valueOf(Long.parseLong(text));
                case BOOLEAN, STRING, DOUBLE, LIST -> text;
            };
        }
    }

    /** 값을 정한 곳 - 위에 있는 것이 우선, 번호는 응답의 ConfigSource */
    public enum Source {
        TOPIC(1), BROKER(4), DEFAULT(5);

        private final byte code;

        Source(int code) {
            this.code = (byte) code;
        }

        public byte code() {
            return code;
        }
    }

    /** 어디에 어떤 이름으로 정한 값 - 적은 그대로 */
    public record Origin(Source source, String name, String value) {
    }

    /**
     * 토픽 하나에 적용된 값
     *
     * @param origins 같은 설정을 정한 곳 전부 - 우선하는 것부터, 비어 있으면 기본값
     */
    public record Applied(TopicConfig config, String value, List<Origin> origins) {

        public Source source() {
            return origins.isEmpty() ? Source.DEFAULT : origins.getFirst().source;
        }
    }

    /**
     * 값을 물려주는 브로커 설정
     *
     * @param fallback 기본값 - 단위가 다른 설정에 맡기고 비워 둔 것도 있음
     */
    private record BrokerConfig(String name, Optional<String> fallback) {

        private static BrokerConfig unset(String name) {
            return new BrokerConfig(name, Optional.empty());
        }

        private static BrokerConfig preset(String name, Object fallback) {
            return new BrokerConfig(name, Optional.of(String.valueOf(fallback)));
        }
    }

    private final String key;
    private final Type type;
    private final String fallback;
    /** 우선하는 것부터 */
    private final List<BrokerConfig> inherited;

    /** 기본값까지 같은 브로커 설정 하나 */
    TopicConfig(String key, Type type, Object fallback, String brokerKey) {
        this(key, type, fallback, BrokerConfig.preset(brokerKey, fallback));
    }

    TopicConfig(String key, Type type, Object fallback, BrokerConfig... inherited) {
        this.key = key;
        this.type = type;
        this.fallback = String.valueOf(fallback);
        this.inherited = List.of(inherited);
    }

    /** 설정 이름 - retention.ms 모양 */
    public String key() {
        return key;
    }

    public Type type() {
        return type;
    }

    public String documentation() {
        return Documentation.TEXTS.getProperty(key);
    }

    /**
     * @param topic  토픽에 정한 값 - 설정 이름 → 값
     * @param broker 브로커에 직접 정한 값 - 브로커 설정 이름 → 값
     */
    public Applied apply(Map<String, String> topic, Map<String, String> broker) {
        List<Origin> origins = new ArrayList<>();
        find(topic, key, Source.TOPIC).ifPresent(origins::add);
        origins.addAll(inherit(broker));
        return new Applied(this, value(topic, broker), List.copyOf(origins));
    }

    private String value(Map<String, String> topic, Map<String, String> broker) {
        return Stream.concat(Stream.ofNullable(topic.get(key)),
                inherited.stream().map(config -> broker.get(config.name)).flatMap(Stream::ofNullable))
                .findFirst().map(type::normalize).orElse(fallback);
    }

    private List<Origin> inherit(Map<String, String> broker) {
        List<Origin> origins = new ArrayList<>();
        inherited.forEach(config -> find(broker, config.name, Source.BROKER).ifPresent(origins::add));
        inherited.forEach(config -> config.fallback.ifPresent(value ->
                origins.add(new Origin(Source.DEFAULT, config.name, value))));
        // 첫 번째 이름으로 정한 값이 없으면 나머지도 생략 (ConfigHelper.configSynonyms)
        return origins.stream().dropWhile(origin -> !origin.name.equals(inherited.getFirst().name)).toList();
    }

    private static Optional<Origin> find(Map<String, String> values, String name, Source source) {
        return Optional.ofNullable(values.get(name)).map(value -> new Origin(source, name, value));
    }

    /** 처음 물어볼 때 읽음 */
    private static final class Documentation {

        private static final Properties TEXTS = load();

        private static Properties load() {
            Properties texts = new Properties();
            try (Reader reader = new InputStreamReader(
                    TopicConfig.class.getResourceAsStream("topic-configs.properties"), StandardCharsets.UTF_8)) {
                texts.load(reader);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return texts;
        }
    }
}
