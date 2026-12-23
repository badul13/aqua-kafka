package aquakafka.broker;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.FetchSource;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.replica.Replica;
import aquakafka.storage.PartitionLog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * 메시지 읽기 - 원하는 양이 안 모였으면 새 메시지나 제한 시간까지 응답 보류 (KafkaApis.handleFetchRequest, DelayedFetch)
 * 세션 없음 - 늘 0번으로 답해 클라이언트가 매번 파티션을 전부 적어 보냄
 */
final class FetchHandler {

    /** fetch.max.bytes 기본값 */
    private static final int MAX_BYTES = 55 * 1024 * 1024;
    private static final byte READ_COMMITTED = 1;
    /** 세션을 새로 만들거나(0) 안 쓰는(-1) 요청 - 나머지는 있던 세션 이어 쓰기 */
    private static final int INITIAL_EPOCH = 0;
    private static final int FINAL_EPOCH = -1;
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    /** 요청이 가리키는 자리 - 같은 파티션을 두 번 적었으면 마지막 것만 */
    private record Target(String topic, UUID topicId, int partition) {
    }

    private record Wanted(Target target, Topic topic, Topic.Partition partition, Struct request) {

        ReadPosition position() {
            return new ReadPosition(topic.name(), partition.index(), request.int64("FetchOffset"));
        }
    }

    /** @param position 읽기 시작한 자리 - 오류면 null */
    private record Read(Wanted wanted, Struct result, PartitionLog.Position position) {

        int size() {
            return result.records("Records").remaining();
        }

        boolean failed() {
            return position == null;
        }
    }

    /** 요청 전체에 걸리는 조건 */
    private record Limits(FetchSource source, int maxBytes, boolean committedOnly) {

        static Limits of(Struct body) {
            return new Limits(FetchSource.of(body), Math.min(body.int32("MaxBytes"), MAX_BYTES),
                    body.int8("IsolationLevel") == READ_COMMITTED);
        }
    }

    private final Topics topics;

    FetchHandler(Topics topics) {
        this.topics = topics;
    }

    /** @param reading 읽으려는 자리를 받을 곳 */
    CompletableFuture<Struct> handle(Struct body, Consumer<List<ReadPosition>> reading) {
        int epoch = body.int32("SessionEpoch");
        if (epoch != INITIAL_EPOCH && epoch != FINAL_EPOCH) {
            return CompletableFuture.completedFuture(new Struct().error(ErrorCode.FETCH_SESSION_ID_NOT_FOUND));
        }
        Limits limits = Limits.of(body);
        Map<Target, Struct> unknown = new LinkedHashMap<>();
        List<Wanted> wanted = locate(body, unknown);
        reading.accept(wanted.stream().map(Wanted::position).toList());
        int minBytes = Math.min(body.int32("MinBytes"), limits.maxBytes);
        List<Read> reads = read(wanted, limits);
        long size = reads.stream().mapToLong(Read::size).sum();
        int maxWait = body.int32("MaxWaitMs");
        if (maxWait <= 0 || wanted.isEmpty() || size >= minBytes || reads.stream().anyMatch(Read::failed)) {
            return CompletableFuture.completedFuture(respond(reads, unknown));
        }
        return waitFor(reads, !limits.source.follower(), minBytes, maxWait).thenApply(ready -> {
            // 기다리는 사이에 리더가 바뀌었을 수 있음 - 파티션부터 다시 찾기
            Map<Target, Struct> gone = new LinkedHashMap<>();
            return respond(read(locate(body, gone), limits), gone);
        });
    }

    /** @param unknown 못 찾은 자리의 오류 응답을 담을 곳 */
    private List<Wanted> locate(Struct body, Map<Target, Struct> unknown) {
        List<Wanted> wanted = new ArrayList<>();
        targets(body).forEach((target, request) -> {
            Topic topic = topics.find(target.topicId, target.topic);
            Topic.Partition partition = topic == null ? null : topic.partition(target.partition);
            if (partition != null) {
                wanted.add(new Wanted(target, topic, partition, request));
            } else {
                boolean unknownId = topic == null && !target.topicId.equals(Uuids.ZERO);
                unknown.put(target, failed(unknownId ? ErrorCode.UNKNOWN_TOPIC_ID
                        : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION).set("AbortedTransactions", List.of()));
            }
        });
        return wanted;
    }

    private static Map<Target, Struct> targets(Struct body) {
        Map<Target, Struct> targets = new LinkedHashMap<>();
        for (Struct topic : body.structs("Topics")) {
            for (Struct partition : topic.structs("Partitions")) {
                targets.put(new Target(topic.string("Topic"), topic.uuid("TopicId"), partition.int32("Partition")),
                        partition);
            }
        }
        return targets;
    }

    /**
     * 파티션들의 새 메시지가 minBytes 만큼 모이거나 maxWait 가 지나면 끝남
     *
     * @param visibleOnly 소비자에게 보이는 것만 셈
     */
    private static CompletableFuture<Void> waitFor(List<Read> reads, boolean visibleOnly, int minBytes,
                                                   int maxWait) {
        CompletableFuture<Void> ready = new CompletableFuture<>();
        Runnable check = () -> {
            if (enough(reads, visibleOnly, minBytes)) {
                ready.complete(null);
            }
        };
        reads.forEach(read -> read.wanted.partition.replica().watch(check));
        // 처음 읽고 나서 등록하기까지 사이에 들어온 메시지
        check.run();
        return ready.completeOnTimeout(null, maxWait, TimeUnit.MILLISECONDS)
                .whenComplete((done, e) -> reads.forEach(read -> read.wanted.partition.replica().unwatch(check)));
    }

    /** 더 기다릴 필요가 없는지 (DelayedFetch.tryComplete) */
    private static boolean enough(List<Read> reads, boolean visibleOnly, int minBytes) {
        long available = 0;
        for (Read read : reads) {
            Replica replica = read.wanted.partition.replica();
            try {
                long bytes = replica.log().bytesAfter(read.position, visibleOnly);
                if (bytes < 0 || !replica.leading()) {
                    // 읽던 파일이 다 찼거나 잘렸거나 리더가 아님 - 더 기다려도 늘지 않음
                    return true;
                }
                available += Math.min(bytes, read.wanted.request.int32("PartitionMaxBytes"));
            } catch (IOException e) {
                // 다시 읽을 때 오류로 응답
                return true;
            }
        }
        return available >= minBytes;
    }

    /** 요청 순서대로 전체 상한까지 - 첫 배치는 상한보다 커도 온전히, 큰 메시지에서 소비가 멈추지 않게 */
    private static List<Read> read(List<Wanted> wanted, Limits limits) {
        List<Read> reads = new ArrayList<>();
        int left = limits.maxBytes;
        boolean nothingYet = true;
        for (Wanted one : wanted) {
            Read read = read(one, limits, left, nothingYet);
            reads.add(read);
            nothingYet &= read.size() == 0;
            left = Math.max(0, left - read.size());
        }
        return reads;
    }

    private static Read read(Wanted wanted, Limits limits, int left, boolean atLeastOne) {
        Topic.Partition partition = wanted.partition;
        FetchSource source = limits.source;
        ErrorCode problem = partition.refusal(wanted.request.int32("CurrentLeaderEpoch"));
        if (problem == null && source.follower() && !partition.replicas().contains(source.broker())) {
            problem = ErrorCode.NOT_LEADER_OR_FOLLOWER;
        }
        if (problem != null) {
            return new Read(wanted, failed(problem), null);
        }
        try {
            long offset = wanted.request.int64("FetchOffset");
            // 소비자는 모든 사본에 있는 데까지, 사본을 채우는 브로커는 끝까지
            PartitionLog.Slice slice = partition.log().read(offset,
                    Math.min(left, wanted.request.int32("PartitionMaxBytes")), atLeastOne, !source.follower());
            if (slice == null) {
                return new Read(wanted, failed(ErrorCode.OFFSET_OUT_OF_RANGE), null);
            }
            if (source.follower()) {
                partition.replica().fetched(source.broker(), source.epoch(), offset, slice.endOffset());
            }
            return new Read(wanted, new Struct().error(ErrorCode.NONE)
                    .set("HighWatermark", slice.highWatermark()).set("LastStableOffset", slice.highWatermark())
                    .set("LogStartOffset", slice.startOffset())
                    .set("AbortedTransactions", limits.committedOnly ? List.of() : null)
                    .set("Records", slice.records()), slice.position());
        } catch (IOException e) {
            wanted.topic.logFailure(partition, "읽기", e);
            return new Read(wanted, failed(ErrorCode.KAFKA_STORAGE_ERROR), null);
        }
    }

    private static Struct failed(ErrorCode error) {
        return new Struct().error(error).set("HighWatermark", -1L).set("AbortedTransactions", null)
                .set("Records", EMPTY);
    }

    /** 읽은 파티션 먼저, 모르는 파티션은 뒤에 */
    private static Struct respond(List<Read> reads, Map<Target, Struct> unknown) {
        Map<Target, Struct> results = new LinkedHashMap<>();
        reads.forEach(read -> results.put(read.wanted.target, read.result));
        results.putAll(unknown);

        List<Struct> topics = new ArrayList<>();
        Target last = null;
        List<Struct> partitions = null;
        for (Map.Entry<Target, Struct> entry : results.entrySet()) {
            Target target = entry.getKey();
            if (last == null || !last.topic.equals(target.topic) || !last.topicId.equals(target.topicId)) {
                partitions = new ArrayList<>();
                topics.add(new Struct().set("Topic", target.topic).set("TopicId", target.topicId)
                        .set("Partitions", partitions));
            }
            partitions.add(entry.getValue().set("PartitionIndex", target.partition));
            last = target;
        }
        return new Struct().error(ErrorCode.NONE).set("Responses", topics);
    }
}
