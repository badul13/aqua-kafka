package aquakafka.observe;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.broker.Broker;
import aquakafka.broker.ReadPosition;
import aquakafka.broker.Topic;
import aquakafka.cluster.ClusterHistory;
import aquakafka.cluster.ClusterInfo;
import aquakafka.group.GroupInfo;
import aquakafka.protocol.Api;
import aquakafka.protocol.ConsumerProtocol;
import aquakafka.protocol.Dissection;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Uuids;
import aquakafka.replica.Replica;
import aquakafka.storage.PartitionLog;

import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** 화면으로 보내는 JSON - 모양은 dashboard/src/types.ts 와 1:1 */
final class DashboardJson {

    private DashboardJson() {
    }

    /** 접속할 때 한 번 - 도는 동안 바뀌지 않는 값 */
    static String broker(Broker broker, long startedAt) {
        Broker.Config config = broker.config();
        return Json.object(json -> json
                .field("nodeId", config.nodeId())
                .field("clusterId", config.clusterId())
                .field("host", config.host())
                .field("port", config.port())
                .field("startedAt", startedAt)
                // 남은 시간을 계산하는 브라우저의 시계가 다를 수 있음
                .field("now", System.currentTimeMillis())
                .objects("apis", Api.open(), DashboardJson::api));
    }

    private static void api(Json json, Api api) {
        json.field("key", api.key())
                .field("name", api.label())
                .field("min", api.minVersion())
                .field("max", api.maxVersion());
    }

    static String state(Broker broker, List<ConnectionInfo> connections, long exchanges) {
        int nodeId = broker.config().nodeId();
        ClusterInfo cluster = broker.cluster();
        return Json.object(json -> json
                .field("requests", exchanges)
                .field("controller", cluster.controller())
                .objects("brokers", cluster.brokers(), DashboardJson::node)
                .objects("changes", cluster.changes(), DashboardJson::change)
                .objects("topics", broker.topics().all(), (each, topic) -> topic(each, topic, nodeId))
                .objects("groups", broker.groups(), DashboardJson::group)
                .objects("connections", connections, DashboardJson::connection));
    }

    private static void node(Json json, ClusterInfo.BrokerInfo broker) {
        json.field("id", broker.id())
                .field("host", broker.host())
                .field("port", broker.port())
                .field("state", broker.state().name());
    }

    private static void change(Json json, ClusterHistory.Change change) {
        json.field("at", change.at())
                .field("kind", change.what().kind().name())
                .field("broker", change.what().broker())
                .field("from", change.what().from())
                .objects("moved", change.partitions().entrySet(), (each, moved) ->
                        partitions(each, moved.getKey(), moved.getValue()));
    }

    private static void partitions(Json json, String topic, Collection<Integer> partitions) {
        json.field("topic", topic).numbers("partitions", partitions);
    }

    private static void topic(Json json, Topic topic, int nodeId) {
        json.field("name", topic.name())
                .field("id", Uuids.text(topic.id()))
                .field("createdAt", topic.createdAt())
                .objects("partitions", topic.partitions(), (each, partition) -> partition(each, partition, nodeId));
    }

    private static void partition(Json json, Topic.Partition partition, int nodeId) {
        Optional<PartitionLog> stored = partition.stored().map(Replica::log);
        json.field("index", partition.index())
                .field("leader", partition.leader())
                .field("epoch", partition.leaderEpoch())
                .field("stored", stored.isPresent())
                .field("synced", stored.isPresent() && partition.isr().contains(nodeId))
                .field("startOffset", stored.map(PartitionLog::startOffset).orElse(0L))
                .field("endOffset", stored.map(PartitionLog::endOffset).orElse(0L))
                .numbers("replicas", partition.replicas())
                .numbers("isr", partition.isr());
    }

    private static void group(Json json, GroupInfo group) {
        json.field("id", group.id())
                .field("state", group.state())
                .field("protocol", group.protocol())
                .field("generation", group.generation())
                .field("leader", group.leader())
                .field("cause", group.cause() == null ? null : group.cause().name())
                .field("causedBy", group.causedBy())
                .field("waitUntil", group.waitUntil())
                .objects("members", group.members(), DashboardJson::member)
                .objects("offsets", group.offsets(), DashboardJson::committed);
    }

    private static void member(Json json, GroupInfo.MemberInfo member) {
        json.field("id", member.id())
                .field("instanceId", member.instanceId())
                .field("client", member.clientId())
                .field("host", member.host())
                .field("ready", member.ready())
                .field("sessionTimeout", member.sessionTimeout())
                .field("expiresAt", member.expiresAt())
                .objects("assigned", ConsumerProtocol.assigned(member.assignment()), (each, topic) ->
                        partitions(each, topic.string(TOPIC), topic.int32s(PARTITION_NUMBERS)));
    }

    private static void committed(Json json, GroupInfo.Committed offset) {
        json.field("topic", offset.topic())
                .field("partition", offset.partition())
                .field("offset", offset.offset());
    }

    private static void connection(Json json, ConnectionInfo connection) {
        json.field("id", connection.id())
                .field("remote", connection.remote())
                .field("openedAt", connection.openedAt())
                .field("client", connection.client())
                .field("software", connection.software())
                .field("member", connection.member())
                .field("requests", connection.requests())
                .objects("reads", connection.reads(), DashboardJson::read);
    }

    private static void read(Json json, ReadPosition read) {
        json.field("topic", read.topic())
                .field("partition", read.partition())
                .field("offset", read.offset());
    }

    static String events(List<Event> events) {
        return Json.array(events, DashboardJson::event);
    }

    private static void event(Json json, Event event) {
        json.field("seq", event.seq())
                .field("at", event.at())
                .field("connection", event.connection());
        switch (event) {
            case Event.Opened opened -> json.field("type", "opened").field("remote", opened.remote());
            case Event.Closed closed -> json.field("type", "closed").field("reason", closed.reason());
            case Event.Exchange exchange -> summary(json, exchange);
        }
    }

    private static void summary(Json json, Event.Exchange exchange) {
        json.field("type", "exchange")
                .field("apiKey", exchange.head().apiKey())
                .field("api", exchange.head().api())
                .field("version", exchange.head().version())
                .field("correlationId", exchange.head().correlationId())
                .field("client", exchange.head().client())
                .field("nanos", exchange.nanos())
                .field("requestSize", exchange.request().size())
                .field("responseSize", exchange.response().size())
                .field("error", errorName(exchange.error()))
                .field("problem", exchange.problem())
                .field("line", exchange.line())
                .field("repeats", exchange.repeats())
                .field("question", exchange.narration().question())
                .field("answer", exchange.narration().answer())
                .field("group", exchange.narration().group())
                .strings("topics", exchange.narration().topics())
                .field("all", exchange.narration().all())
                .field("refused", exchange.narration().refused());
    }

    private static String errorName(int code) {
        return code == 0 ? null : ErrorCode.of(code).name();
    }

    /** 요청 하나의 바이트와 필드 - 화면이 고를 때만 만듦 */
    static String wire(Event.Exchange exchange) {
        Event.Kept request = exchange.request();
        Event.Kept response = exchange.response();
        return Json.object(json -> {
            json.field("seq", exchange.seq())
                    .object("request", each -> message(each, request, Dissection.request(request.bytes())));
            if (response.size() == 0) {
                json.field("response", (String) null);
            } else {
                json.object("response", each -> message(each, response, Dissection.response(
                        exchange.head().apiKey(), exchange.head().version(), response.bytes())));
            }
        });
    }

    private static void message(Json json, Event.Kept kept, Dissection.Result result) {
        int length = kept.bytes().length;
        json.field("size", kept.size())
                .field("hex", HexFormat.of().formatHex(kept.bytes()))
                .field("headerEnd", result.headerEnd())
                // 앞부분만 보관한 메시지는 끝이 모자란 게 당연 - 문제로 표시하지 않음
                .field("problem", length < kept.size() ? null : result.problem())
                .objects("fields", result.spans(), (each, span) -> span(each, span, length));
    }

    /** @param length 보관한 길이 - 잘린 메시지에서 끝을 못 본 필드의 끝 */
    private static void span(Json json, Spans.Span span, int length) {
        json.field("depth", span.depth())
                .field("name", span.name())
                .field("type", span.type())
                .field("start", span.start())
                .field("end", span.end() < 0 ? length : span.end())
                .field("prefix", span.prefix())
                .field("value", span.value());
    }
}
