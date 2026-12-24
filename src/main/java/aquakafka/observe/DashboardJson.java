package aquakafka.observe;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.broker.Broker;
import aquakafka.broker.ReadPosition;
import aquakafka.broker.Topic;
import aquakafka.group.GroupInfo;
import aquakafka.protocol.Api;
import aquakafka.protocol.ConsumerProtocol;
import aquakafka.protocol.Dissection;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.replica.Replica;
import aquakafka.storage.PartitionLog;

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
        StringBuilder out = new StringBuilder("{");
        Json.field(out, "nodeId", config.nodeId());
        Json.field(out, "clusterId", config.clusterId());
        Json.field(out, "host", config.host());
        Json.field(out, "port", config.port());
        Json.field(out, "startedAt", startedAt);
        // 남은 시간을 계산하는 브라우저의 시계가 다를 수 있음
        Json.field(out, "now", System.currentTimeMillis());
        Json.name(out, "apis");
        out.append('[');
        for (Api api : Api.open()) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "key", api.key());
            Json.field(out, "name", api.label());
            Json.field(out, "min", api.minVersion());
            Json.field(out, "max", api.maxVersion());
            out.append('}');
        }
        return out.append("]}").toString();
    }

    static String state(Broker broker, List<ConnectionInfo> connections, long exchanges) {
        StringBuilder out = new StringBuilder("{");
        Json.field(out, "requests", exchanges);
        Json.name(out, "topics");
        out.append('[');
        for (Topic topic : broker.topics().all()) {
            Json.separate(out);
            topic(out, topic);
        }
        out.append(']');
        Json.name(out, "groups");
        out.append('[');
        for (GroupInfo group : broker.groups()) {
            Json.separate(out);
            group(out, group);
        }
        out.append(']');
        Json.name(out, "connections");
        out.append('[');
        for (ConnectionInfo connection : connections) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "id", connection.id());
            Json.field(out, "remote", connection.remote());
            Json.field(out, "openedAt", connection.openedAt());
            Json.field(out, "client", connection.client());
            Json.field(out, "software", connection.software());
            Json.field(out, "member", connection.member());
            Json.field(out, "requests", connection.requests());
            Json.name(out, "reads");
            out.append('[');
            for (ReadPosition read : connection.reads()) {
                Json.separate(out);
                out.append('{');
                Json.field(out, "topic", read.topic());
                Json.field(out, "partition", read.partition());
                Json.field(out, "offset", read.offset());
                out.append('}');
            }
            out.append(']');
            out.append('}');
        }
        return out.append("]}").toString();
    }

    private static void topic(StringBuilder out, Topic topic) {
        out.append('{');
        Json.field(out, "name", topic.name());
        Json.field(out, "id", Uuids.text(topic.id()));
        Json.field(out, "createdAt", topic.createdAt());
        Json.name(out, "partitions");
        out.append('[');
        for (Topic.Partition partition : topic.partitions()) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "index", partition.index());
            Json.field(out, "leader", partition.leader());
            Json.field(out, "epoch", partition.leaderEpoch());
            // 다른 브로커에만 있는 메시지는 아직 표시 없음
            Optional<PartitionLog> stored = partition.stored().map(Replica::log);
            Json.field(out, "startOffset", stored.map(PartitionLog::startOffset).orElse(0L));
            Json.field(out, "endOffset", stored.map(PartitionLog::endOffset).orElse(0L));
            Json.name(out, "replicas");
            out.append(partition.replicas());
            Json.name(out, "isr");
            out.append(partition.isr());
            out.append('}');
        }
        out.append("]}");
    }

    private static void group(StringBuilder out, GroupInfo group) {
        out.append('{');
        Json.field(out, "id", group.id());
        Json.field(out, "state", group.state());
        Json.field(out, "protocol", group.protocol());
        Json.field(out, "generation", group.generation());
        Json.field(out, "leader", group.leader());
        Json.field(out, "cause", group.cause() == null ? null : group.cause().name());
        Json.field(out, "causedBy", group.causedBy());
        Json.field(out, "waitUntil", group.waitUntil());
        Json.name(out, "members");
        out.append('[');
        for (GroupInfo.MemberInfo member : group.members()) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "id", member.id());
            Json.field(out, "instanceId", member.instanceId());
            Json.field(out, "client", member.clientId());
            Json.field(out, "host", member.host());
            Json.field(out, "ready", member.ready());
            Json.field(out, "sessionTimeout", member.sessionTimeout());
            Json.field(out, "expiresAt", member.expiresAt());
            Json.name(out, "assigned");
            out.append('[');
            for (Struct topic : ConsumerProtocol.assigned(member.assignment())) {
                Json.separate(out);
                out.append('{');
                Json.field(out, "topic", topic.string(TOPIC));
                Json.name(out, "partitions");
                out.append(topic.int32s(PARTITION_NUMBERS));
                out.append('}');
            }
            out.append("]}");
        }
        out.append(']');
        Json.name(out, "offsets");
        out.append('[');
        for (GroupInfo.Committed offset : group.offsets()) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "topic", offset.topic());
            Json.field(out, "partition", offset.partition());
            Json.field(out, "offset", offset.offset());
            out.append('}');
        }
        out.append("]}");
    }

    static String events(List<Event> events) {
        StringBuilder out = new StringBuilder("[");
        for (Event event : events) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "seq", event.seq());
            Json.field(out, "at", event.at());
            Json.field(out, "connection", event.connection());
            switch (event) {
                case Event.Opened opened -> {
                    Json.field(out, "type", "opened");
                    Json.field(out, "remote", opened.remote());
                }
                case Event.Closed closed -> {
                    Json.field(out, "type", "closed");
                    Json.field(out, "reason", closed.reason());
                }
                case Event.Exchange exchange -> summary(out, exchange);
            }
            out.append('}');
        }
        return out.append(']').toString();
    }

    private static void summary(StringBuilder out, Event.Exchange exchange) {
        Json.field(out, "type", "exchange");
        Json.field(out, "apiKey", exchange.head().apiKey());
        Json.field(out, "api", exchange.head().api());
        Json.field(out, "version", exchange.head().version());
        Json.field(out, "correlationId", exchange.head().correlationId());
        Json.field(out, "client", exchange.head().client());
        Json.field(out, "nanos", exchange.nanos());
        Json.field(out, "requestSize", exchange.request().size());
        Json.field(out, "responseSize", exchange.response().size());
        Json.field(out, "error", errorName(exchange.error()));
        Json.field(out, "problem", exchange.problem());
        Json.field(out, "line", exchange.line());
        Json.field(out, "repeats", exchange.repeats());
        Json.field(out, "question", exchange.narration().question());
        Json.field(out, "answer", exchange.narration().answer());
        Json.field(out, "group", exchange.narration().group());
        Json.name(out, "topics");
        out.append('[');
        for (String topic : exchange.narration().topics()) {
            Json.separate(out);
            Json.string(out, topic);
        }
        out.append(']');
        Json.field(out, "all", exchange.narration().all());
        Json.field(out, "refused", exchange.narration().refused());
    }

    private static String errorName(int code) {
        return code == 0 ? null : ErrorCode.of(code).name();
    }

    /** 요청 하나의 바이트와 필드 - 화면이 고를 때만 만듦 */
    static String wire(Event.Exchange exchange) {
        StringBuilder out = new StringBuilder("{");
        Json.field(out, "seq", exchange.seq());
        Json.name(out, "request");
        message(out, exchange.request(), Dissection.request(exchange.request().bytes()));
        Json.name(out, "response");
        if (exchange.response().size() == 0) {
            out.append("null");
        } else {
            message(out, exchange.response(), Dissection.response(exchange.head().apiKey(), exchange.head().version(),
                    exchange.response().bytes()));
        }
        return out.append('}').toString();
    }

    private static void message(StringBuilder out, Event.Kept kept, Dissection.Result result) {
        int length = kept.bytes().length;
        out.append('{');
        Json.field(out, "size", kept.size());
        Json.field(out, "hex", HexFormat.of().formatHex(kept.bytes()));
        Json.field(out, "headerEnd", result.headerEnd());
        // 앞부분만 보관한 메시지는 끝이 모자란 게 당연 - 문제로 표시하지 않음
        Json.field(out, "problem", length < kept.size() ? null : result.problem());
        Json.name(out, "fields");
        out.append('[');
        for (Spans.Span span : result.spans()) {
            Json.separate(out);
            out.append('{');
            Json.field(out, "depth", span.depth());
            Json.field(out, "name", span.name());
            Json.field(out, "type", span.type());
            Json.field(out, "start", span.start());
            Json.field(out, "end", span.end() < 0 ? length : span.end());
            Json.field(out, "prefix", span.prefix());
            Json.field(out, "value", span.value());
            out.append('}');
        }
        out.append("]}");
    }
}
