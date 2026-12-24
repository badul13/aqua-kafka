package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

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
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * 메시지 읽기 - 원하는 양이 안 모였으면 새 메시지나 제한 시간까지 응답 보류 (KafkaApis.handleFetchRequest, DelayedFetch)
 * 세션 없음 - 늘 0번으로 답해 클라이언트가 매번 파티션을 전부 적어 보냄
 */
final class FetchHandler implements AutoCloseable {

    /** fetch.max.bytes 기본값 */
    private static final int FETCH_LIMIT = 55 * 1024 * 1024;
    private static final byte READ_COMMITTED = 1;
    /** 세션을 새로 만들거나(0) 안 쓰는(-1) 요청 - 나머지는 있던 세션 이어 쓰기 */
    private static final int INITIAL_EPOCH = 0;
    private static final int FINAL_EPOCH = -1;
    /** 새 리더를 알려 주는 첫 버전 */
    private static final int NEW_LEADER_VERSION = 16;
    private static final int NO_EPOCH = -1;
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);

    /** 요청이 가리키는 자리 - 같은 파티션을 두 번 적었으면 마지막 것만 */
    private record Target(String topic, UUID topicId, int partition) {
    }

    private record Wanted(Target target, Topic.Partition partition, Struct request) {

        ReadPosition position() {
            return new ReadPosition(partition.topic(), partition.index(), request.int64(FETCH_OFFSET));
        }
    }

    /** @param position 읽기 시작한 자리 - 더 기다릴 것 없이 답할 오류나 갈라진 자리면 없음 */
    private record Read(Wanted wanted, Struct result, Optional<PartitionLog.Position> position) {

        static Read urgent(Wanted wanted, Struct result) {
            return new Read(wanted, result, Optional.empty());
        }

        int size() {
            return result.bytes(RECORDS).remaining();
        }

        boolean urgent() {
            return position.isEmpty();
        }
    }

    /** 요청 전체에 걸리는 조건 */
    private record Limits(FetchSource source, int maxBytes, boolean committedOnly) {

        static Limits of(Struct body) {
            return new Limits(FetchSource.of(body), Math.min(body.int32(MAX_BYTES), FETCH_LIMIT),
                    body.int8(ISOLATION_LEVEL) == READ_COMMITTED);
        }
    }

    private final Topics topics;
    /** 기다리던 읽기를 마저 하는 스레드 - 메시지를 쓴 스레드나 시간을 재는 스레드를 붙잡지 않게, 닫은 뒤의 일은 버림 */
    private final ExecutorService readers = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 0, TimeUnit.SECONDS,
            new SynchronousQueue<>(), Thread.ofVirtual().name("fetch-", 0).factory(),
            new ThreadPoolExecutor.DiscardPolicy());

    FetchHandler(Topics topics) {
        this.topics = topics;
    }

    /** @param reading 읽으려는 자리를 받을 곳 */
    CompletableFuture<Struct> handle(int version, Struct body, Consumer<List<ReadPosition>> reading) {
        int epoch = body.int32(SESSION_EPOCH);
        if (epoch != INITIAL_EPOCH && epoch != FINAL_EPOCH) {
            return CompletableFuture.completedFuture(new Struct().error(ErrorCode.FETCH_SESSION_ID_NOT_FOUND));
        }
        Limits limits = Limits.of(body);
        Map<Target, Struct> unknown = new LinkedHashMap<>();
        List<Wanted> wanted = locate(body, unknown);
        reading.accept(wanted.stream().map(Wanted::position).toList());
        int minBytes = Math.min(body.int32(MIN_BYTES), limits.maxBytes);
        List<Read> reads = read(wanted, limits);
        long size = reads.stream().mapToLong(Read::size).sum();
        int maxWait = body.int32(MAX_WAIT_MS);
        if (maxWait <= 0 || wanted.isEmpty() || size >= minBytes || reads.stream().anyMatch(Read::urgent)) {
            return CompletableFuture.completedFuture(respond(version, reads, unknown));
        }
        return waitFor(reads, !limits.source.follower(), minBytes, maxWait).thenApplyAsync(ready -> {
            // 기다리는 사이에 리더가 바뀌었을 수 있음 - 파티션부터 다시 찾기
            Map<Target, Struct> gone = new LinkedHashMap<>();
            return respond(version, read(locate(body, gone), limits), gone);
        }, readers);
    }

    /** @param unknown 못 찾은 자리의 오류 응답을 담을 곳 */
    private List<Wanted> locate(Struct body, Map<Target, Struct> unknown) {
        List<Wanted> wanted = new ArrayList<>();
        targets(body).forEach((target, request) -> {
            Optional<Topic> topic = topics.find(target.topicId, target.topic);
            topic.flatMap(found -> found.partition(target.partition)).ifPresentOrElse(
                    partition -> wanted.add(new Wanted(target, partition, request)), () -> {
                        boolean unknownId = topic.isEmpty() && !target.topicId.equals(Uuids.ZERO);
                        unknown.put(target, failed(unknownId ? ErrorCode.UNKNOWN_TOPIC_ID
                                : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION).set(ABORTED_TRANSACTIONS, List.of()));
                    });
        });
        return wanted;
    }

    private static Map<Target, Struct> targets(Struct body) {
        Map<Target, Struct> targets = new LinkedHashMap<>();
        for (Struct topic : body.structs(TOPICS)) {
            for (Struct partition : topic.structs(PARTITIONS)) {
                targets.put(new Target(topic.string(TOPIC), topic.uuid(TOPIC_ID), partition.int32(PARTITION)),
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
                long bytes = replica.log().bytesAfter(read.position.orElseThrow(), visibleOnly);
                if (bytes < 0 || !replica.leads(read.wanted.partition.leaderEpoch())) {
                    // 읽던 파일이 다 찼거나 잘렸거나 리더가 바뀜 - 더 기다려도 늘지 않음
                    return true;
                }
                available += Math.min(bytes, read.wanted.request.int32(PARTITION_MAX_BYTES));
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
        // 음수는 모두 모른다는 뜻 (FetchRequest.optionalEpoch)
        ErrorCode problem = partition.refusal(Math.max(NO_EPOCH, wanted.request.int32(CURRENT_LEADER_EPOCH)));
        if (problem == ErrorCode.NONE && source.follower() && !partition.replicas().contains(source.broker())) {
            problem = ErrorCode.NOT_LEADER_OR_FOLLOWER;
        }
        if (problem != ErrorCode.NONE) {
            return Read.urgent(wanted, failed(problem));
        }
        try {
            long offset = wanted.request.int64(FETCH_OFFSET);
            int lastEpoch = wanted.request.int32(LAST_FETCHED_EPOCH);
            Optional<PartitionLog.EpochEnd> shared = lastEpoch <= NO_EPOCH ? Optional.empty()
                    : partition.log().divergence(lastEpoch, offset);
            if (shared.isPresent()) {
                return Read.urgent(wanted, diverging(partition.log(), shared.get(), offset));
            }
            // 소비자는 모든 사본에 있는 데까지, 사본을 채우는 브로커는 끝까지
            Optional<PartitionLog.Slice> found = partition.log().read(offset,
                    Math.min(left, wanted.request.int32(PARTITION_MAX_BYTES)), atLeastOne, !source.follower());
            if (found.isEmpty()) {
                return Read.urgent(wanted, failed(ErrorCode.OFFSET_OUT_OF_RANGE));
            }
            PartitionLog.Slice slice = found.get();
            if (source.follower()) {
                partition.replica().fetched(source.broker(), source.epoch(), partition.leaderEpoch(), offset,
                        slice.endOffset());
            }
            return new Read(wanted, new Struct().error(ErrorCode.NONE)
                    .set(HIGH_WATERMARK, slice.highWatermark()).set(LAST_STABLE_OFFSET, slice.highWatermark())
                    .set(LOG_START_OFFSET, slice.startOffset())
                    .set(ABORTED_TRANSACTIONS, limits.committedOnly ? List.of() : null)
                    .set(RECORDS, slice.records()), Optional.of(slice.position()));
        } catch (IOException e) {
            partition.logFailure("읽기", e);
            return Read.urgent(wanted, failed(ErrorCode.KAFKA_STORAGE_ERROR));
        }
    }

    /**
     * 읽던 쪽의 끝이 이 리더에 없음 - 앞 리더가 확정하지 못한 메시지를 가져간 것
     *
     * @param shared 같을 수도 있는 가장 가까운 끝 - 여기서부터 다시 맞춤
     */
    private static Struct diverging(PartitionLog log, PartitionLog.EpochEnd shared, long offset) {
        if (!shared.known() || offset < log.startOffset()) {
            return failed(ErrorCode.OFFSET_OUT_OF_RANGE);
        }
        return new Struct().error(ErrorCode.NONE)
                .set(HIGH_WATERMARK, log.highWatermark()).set(LAST_STABLE_OFFSET, log.highWatermark())
                .set(LOG_START_OFFSET, log.startOffset())
                .set(DIVERGING_EPOCH, new Struct().set(EPOCH, shared.epoch()).set(END_OFFSET, shared.offset()))
                .set(ABORTED_TRANSACTIONS, null).set(RECORDS, EMPTY);
    }

    private static Struct failed(ErrorCode error) {
        return new Struct().error(error).set(HIGH_WATERMARK, -1L).set(ABORTED_TRANSACTIONS, null)
                .set(RECORDS, EMPTY);
    }

    /** 읽은 파티션 먼저, 모르는 파티션은 뒤에 */
    private Struct respond(int version, List<Read> reads, Map<Target, Struct> unknown) {
        Map<Target, Struct> results = new LinkedHashMap<>();
        NewLeaders leaders = new NewLeaders(topics.cluster(), ErrorCode.NOT_LEADER_OR_FOLLOWER,
                ErrorCode.FENCED_LEADER_EPOCH);
        for (Read read : reads) {
            results.put(read.wanted.target, read.result);
            if (version >= NEW_LEADER_VERSION) {
                leaders.tell(read.result, read.wanted.partition);
            }
        }
        results.putAll(unknown);

        List<Struct> responses = new ArrayList<>();
        Target last = null;
        List<Struct> partitions = null;
        for (Map.Entry<Target, Struct> entry : results.entrySet()) {
            Target target = entry.getKey();
            if (last == null || !last.topic.equals(target.topic) || !last.topicId.equals(target.topicId)) {
                partitions = new ArrayList<>();
                responses.add(new Struct().set(TOPIC, target.topic).set(TOPIC_ID, target.topicId)
                        .set(PARTITIONS, partitions));
            }
            partitions.add(entry.getValue().set(PARTITION_INDEX, target.partition));
            last = target;
        }
        return new Struct().error(ErrorCode.NONE).set(RESPONSES, responses).set(NODE_ENDPOINTS, leaders.nodes());
    }

    /** 하던 읽기는 마저 - 읽는 중에 끊으면 파일이 닫혀 버림 */
    @Override
    public void close() {
        readers.close();
    }
}
