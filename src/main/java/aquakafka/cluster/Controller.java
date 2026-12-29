package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.*;
import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.cluster.MetadataRecords.Kind;
import aquakafka.protocol.Api;
import aquakafka.protocol.Codec;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.InvalidRequestException;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;
import aquakafka.raft.LeaderChange;
import aquakafka.raft.NotLeaderException;
import aquakafka.raft.Quorum;
import aquakafka.storage.DataFolder;
import aquakafka.storage.KeyValue;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;
import aquakafka.util.BackgroundTimer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 브로커와 토픽을 관리하는 곳 - 브로커마다 하나씩 있고 투표로 뽑힌 하나만 일함 (QuorumController)
 * 바뀐 내용은 __cluster_metadata 에 저장하고, 과반수에 저장된 뒤에 응답
 * 나머지는 확정된 기록을 읽어 같은 모습을 유지
 */
public final class Controller implements Quorum.Listener, AutoCloseable {

    /** 프로듀서 번호를 한 번에 나눠 주는 수 (ProducerIdsBlock.PRODUCER_ID_BLOCK_SIZE) */
    private static final int PRODUCER_ID_BLOCK = 1000;
    private static final int INACTIVE = -1;
    private static final int SESSION_CHECKS = 10;
    /** 브로커가 받아 전달하는 요청 */
    private static final Set<Api> FORWARDED = Set.of(Api.CREATE_TOPICS, Api.CREATE_PARTITIONS, Api.DELETE_TOPICS);

    /** 확정된 모습을 받을 곳 - 한 스레드에서 차례로 */
    public interface Publisher {

        /** @param offset 여기까지 반영된 모습 */
        void publish(ClusterImage image, long offset);
    }

    /** 브로커 하나의 단계 (BrokerControlState) */
    private enum Stage {
        /** 준비 중 - 등록 기록을 아직 못 읽음 */
        FENCED,
        RUNNING,
        /** 맡은 파티션을 넘기는 중 */
        LEAVING,
        /** 이제 꺼도 됨 */
        GONE
    }

    /** @param offset 이 기록까지 확정되면 응답 */
    private record Reply(long offset, Struct response, CompletableFuture<Struct> future) {
    }

    private final ClusterConfig config;
    private final DataFolder folder;
    private final Publisher publisher;
    private final Quorum quorum;
    private final ScheduledExecutorService timer;

    /** 확정된 모습 - 전하는 스레드만 바꿈 */
    private volatile ClusterImage image = ClusterImage.EMPTY;
    private volatile long applied = -1;
    private final ClusterHistory history = new ClusterHistory();

    /** 여기부터는 일하는 동안만 - 이 객체의 락 안에서 */
    private int term = INACTIVE;
    /** 아직 확정되지 않은 것까지 반영한 모습 - 다음 요청은 이 위에서 판단 */
    private ClusterImage planned;
    private final Sessions sessions;
    private final Deque<Reply> replies = new ArrayDeque<>();

    /** @param log __cluster_metadata 의 로그 */
    public Controller(ClusterConfig config, DataFolder folder, PartitionLog log, Path directory, Publisher publisher)
            throws IOException {
        this.config = config;
        this.folder = folder;
        this.publisher = publisher;
        sessions = new Sessions(config.sessionTimeout());
        quorum = new Quorum(new Quorum.Config(config.nodeId(), folder.clusterId(), folder.directoryId(),
                config.voters(), config.quorum()), log, directory, this);
        timer = BackgroundTimer.create("controller-timer");
    }

    public void start() {
        quorum.start();
        repeat(Math.max(1, config.sessionTimeout() / SESSION_CHECKS), "브로커 확인", this::expireSessions);
        repeat(config.balanceInterval(), "리더 되돌리기", this::balance);
    }

    /** 컨트롤러로 일하는 동안에만 */
    private void repeat(long period, String name, Runnable task) {
        timer.scheduleWithFixedDelay(() -> {
            try {
                synchronized (this) {
                    if (term != INACTIVE) {
                        task.run();
                    }
                }
            } catch (NotLeaderException e) {
                // 그 사이에 물러남 - 새 컨트롤러가 처리
            } catch (RuntimeException e) {
                System.err.printf("[aqua-kafka] %s 실패: %s%n", name, e);
            }
        }, period, period, TimeUnit.MILLISECONDS);
    }

    /** 끄기 전에 - 일하던 중이면 다음 컨트롤러를 바로 뽑게 */
    public void leave() {
        quorum.resign();
    }

    @Override
    public void close() {
        // 쓰는 중에 끊으면 파일이 닫혀 버림 - 하던 것은 마저
        timer.shutdown();
        quorum.close();
    }

    /** 지금 일하는 컨트롤러 - 모르면 -1 */
    public int leader() {
        return quorum.leader();
    }

    public ClusterInfo info() {
        ClusterImage now = image;
        List<ClusterInfo.BrokerInfo> brokers = config.voters().stream().map(voter ->
                new ClusterInfo.BrokerInfo(voter.id(), voter.host(), voter.port(), state(now, voter.id()))).toList();
        return new ClusterInfo(leader(), brokers, history.recent());
    }

    private static ClusterInfo.State state(ClusterImage image, int broker) {
        if (!image.alive(broker)) {
            return ClusterInfo.State.OFF;
        }
        return image.active(broker) ? ClusterInfo.State.ON : ClusterInfo.State.LEAVING;
    }

    /** 다른 브로커가 보낸 요청 - 저장이 필요하면 확정된 뒤에 끝남 */
    public CompletableFuture<Struct> handle(Api api, Struct body) {
        try {
            return switch (api) {
                case VOTE -> completedFuture(quorum.vote(body));
                case BEGIN_QUORUM_EPOCH -> completedFuture(quorum.begin(body));
                case END_QUORUM_EPOCH -> completedFuture(quorum.end(body));
                case FETCH -> quorum.fetch(body);
                case ENVELOPE -> forwarded(body);
                case BROKER_REGISTRATION -> register(body);
                case BROKER_HEARTBEAT -> heartbeat(body);
                case ALLOCATE_PRODUCER_IDS -> allocateProducerIds(body);
                case ALTER_PARTITION -> alterPartition(body);
                default -> throw new IllegalArgumentException(api.toString());
            };
        } catch (NotLeaderException e) {
            return completedFuture(new Struct().error(ErrorCode.NOT_CONTROLLER));
        }
    }

    // ── 확정된 기록을 받음 ───────────────────────────────

    @Override
    public void committed(RecordBatch batch) throws IOException {
        ClusterImage next = image.with(batch);
        history.committed(batch.baseTimestamp(), image, next);
        LeaderChange.leader(batch).ifPresent(leader -> history.elected(batch.baseTimestamp(), leader));
        image = next;
        applied = batch.lastOffset();
    }

    /** 이 브로커에 반영한 뒤에 응답 - 응답을 받고 바로 온 요청이 옛 모습을 보지 않게 */
    @Override
    public void caughtUp() {
        publisher.publish(image, applied);
        List<Reply> ready = new ArrayList<>();
        synchronized (this) {
            while (!replies.isEmpty() && replies.getFirst().offset <= applied) {
                ready.add(replies.removeFirst());
            }
        }
        ready.forEach(reply -> reply.future.complete(reply.response));
    }

    @Override
    public synchronized void elected(int epoch) {
        term = epoch;
        planned = image;
        sessions.restart(planned.members());
        moveOldTopics();
    }

    @Override
    public void resigned() {
        List<Reply> lost;
        synchronized (this) {
            term = INACTIVE;
            planned = null;
            lost = List.copyOf(replies);
            replies.clear();
        }
        // 확정됐는지 모름 - 보낸 쪽이 새 컨트롤러에 다시
        lost.forEach(reply -> reply.future.complete(new Struct().error(ErrorCode.NOT_CONTROLLER)));
    }

    /** 토픽 목록을 혼자 저장하던 때의 폴더 - 처음 한 번 옮김 */
    private void moveOldTopics() {
        folder.old().ifPresent(this::move);
    }

    private void move(DataFolder.OldMetadata old) {
        if (planned.topics().isEmpty()) {
            List<Integer> self = List.of(config.nodeId());
            for (DataFolder.OldTopic topic : old.topics()) {
                List<ClusterImage.Partition> partitions = new ArrayList<>();
                for (int i = 0; i < topic.partitions(); i++) {
                    partitions.add(new ClusterImage.Partition(i, self, self, config.nodeId(), 0, 0));
                }
                write(topic.createdAt(), new ClusterImage.TopicInfo(topic.name(), topic.id(), topic.createdAt(),
                        partitions).records(), new Struct());
            }
        }
        write(System.currentTimeMillis(), List.of(Kind.PRODUCER_IDS.record(new Struct()
                .set(BROKER_ID, config.nodeId()).set(NEXT_PRODUCER_ID,
                        Math.max(old.producerIdLimit(), planned.nextProducerId())))), new Struct())
                .thenAccept(done -> {
                    try {
                        if (!done.has(ERROR_CODE)) {
                            folder.dropOld();
                        }
                    } catch (IOException e) {
                        System.err.println("[aqua-kafka] 옛 토픽 목록 삭제 실패: " + e);
                    }
                });
    }

    // ── 일하는 동안 ──────────────────────────────────────

    /** @throws NotLeaderException 지금 일하는 컨트롤러가 아님 */
    private void checkActive() {
        if (term == INACTIVE) {
            throw new NotLeaderException();
        }
    }

    private CompletableFuture<Struct> write(List<KeyValue> records, Struct response) {
        return write(System.currentTimeMillis(), records, response);
    }

    /** @return 과반수에 저장되고 이 브로커에 반영되면 response 로 끝남 */
    private CompletableFuture<Struct> write(long timestamp, List<KeyValue> records, Struct response) {
        if (records.isEmpty()) {
            return completedFuture(response);
        }
        try {
            ClusterImage next = planned.with(timestamp, records);
            Reply reply = new Reply(quorum.append(term, timestamp, records), response, new CompletableFuture<>());
            planned = next;
            replies.addLast(reply);
            return reply.future;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 브로커를 켤 때마다 (ClusterControlManager.registerBroker) */
    private synchronized CompletableFuture<Struct> register(Struct request) {
        checkActive();
        if (!request.string(CLUSTER_ID).equals(folder.clusterId())) {
            return completedFuture(new Struct().error(ErrorCode.INCONSISTENT_CLUSTER_ID));
        }
        int id = request.int32(BROKER_ID);
        UUID incarnation = request.uuid(INCARNATION_ID);
        Optional<ClusterImage.Member> before = planned.member(id);
        Optional<ClusterImage.Member> same = before.filter(member -> member.incarnation().equals(incarnation));
        // 이 브로커 자신이면 앞의 것은 확실히 꺼짐 - 데이터 폴더를 한 번에 하나만 쓰므로
        if (same.isEmpty() && id != config.nodeId() && !sessions.silent(id)
                && before.filter(member -> !member.leaving()).isPresent()) {
            return completedFuture(new Struct().error(ErrorCode.DUPLICATE_BROKER_REGISTRATION));
        }
        List<Struct> endpoints = request.structs(LISTENERS).stream()
                .map(one -> one.only(NAME, HOST, PORT, SECURITY_PROTOCOL)).toList();
        if (endpoints.isEmpty()) {
            return completedFuture(new Struct().error(ErrorCode.INVALID_REQUEST));
        }
        List<KeyValue> records = new ArrayList<>();
        if (same.isEmpty()) {
            // 껐다 켠 브로커 - 끄면서 끝을 잃었을 수 있어 다시 따라잡을 때까지 isr 에서 뺌
            sessions.end(id);
            records.addAll(announced(new PartitionChanges(planned).without(id)));
        }
        long epoch = same.map(ClusterImage.Member::epoch).orElseGet(quorum::endOffset);
        records.add(Kind.REGISTER_BROKER.record(new Struct().set(BROKER_ID, id).set(INCARNATION_ID, incarnation)
                .set(BROKER_EPOCH, epoch).set(END_POINTS, endpoints)
                .set(FENCED, same.map(ClusterImage.Member::fenced).orElse(true))
                .set(IN_CONTROLLED_SHUTDOWN, same.map(ClusterImage.Member::leaving).orElse(false))));
        return write(records, new Struct().error(ErrorCode.NONE).set(BROKER_EPOCH, epoch));
    }

    /** 리더를 옮긴 파티션 수를 알림 */
    private static List<KeyValue> announced(PartitionChanges.Update update) {
        if (update.elected() > 0) {
            System.out.printf("[aqua-kafka] 새 리더 선출 · 파티션 %d개%n", update.elected());
        }
        return update.records();
    }

    /** 지금 등록된 그 브로커의 요청인지 */
    private ErrorCode checkEpoch(Struct request) {
        return planned.member(request.int32(BROKER_ID)).map(member ->
                        member.epoch() == request.int64(BROKER_EPOCH) ? ErrorCode.NONE : ErrorCode.STALE_BROKER_EPOCH)
                .orElse(ErrorCode.BROKER_ID_NOT_REGISTERED);
    }

    /** 살아 있다는 소식 - 자기 등록까지 따라온 브로커는 켜진 것으로 (processBrokerHeartbeat) */
    private synchronized CompletableFuture<Struct> heartbeat(Struct request) {
        checkActive();
        ErrorCode problem = checkEpoch(request);
        if (problem != ErrorCode.NONE) {
            return completedFuture(new Struct().error(problem));
        }
        ClusterImage.Member member = planned.member(request.int32(BROKER_ID)).orElseThrow();
        sessions.touch(member.id(), request.int64(CURRENT_METADATA_OFFSET));
        boolean caughtUp = request.int64(CURRENT_METADATA_OFFSET) >= member.epoch();
        Stage next = next(member, caughtUp, request.bool(WANT_FENCE), request.bool(WANT_SHUT_DOWN));
        CompletableFuture<Struct> response = write(records(member, next), new Struct().error(ErrorCode.NONE)
                .set(IS_CAUGHT_UP, caughtUp).set(IS_FENCED, next == Stage.FENCED || next == Stage.GONE)
                .set(SHOULD_SHUT_DOWN, next == Stage.GONE));
        switch (next) {
            case LEAVING -> sessions.handOver(member.id(), quorum.endOffset() - 1);
            case GONE -> sessions.end(member.id());
            case FENCED, RUNNING -> { }
        }
        return response;
    }

    /** 끄는 중이면 맡은 파티션이 없고 나머지 브로커도 모두 알 때까지 기다리게 (calculateNextBrokerState) */
    private Stage next(ClusterImage.Member member, boolean caughtUp, boolean wantFence, boolean wantLeave) {
        if (member.fenced() || wantFence) {
            return wantLeave ? Stage.GONE : caughtUp && !wantFence ? Stage.RUNNING : Stage.FENCED;
        }
        if (!wantLeave && !member.leaving()) {
            return Stage.RUNNING;
        }
        return planned.leads(member.id())
                || member.leaving() && !sessions.handedOver(member.id(), planned.members())
                ? Stage.LEAVING : Stage.GONE;
    }

    /** 다음 단계로 바꾸는 기록 - 그대로면 빈 목록 */
    private List<KeyValue> records(ClusterImage.Member member, Stage next) {
        boolean same = switch (next) {
            case FENCED, GONE -> member.fenced();
            case RUNNING -> !member.fenced();
            case LEAVING -> member.leaving();
        };
        if (same) {
            return List.of();
        }
        System.out.printf("[aqua-kafka] 브로커 %d %s%n", member.id(), switch (next) {
            case FENCED -> "제외";
            case RUNNING -> "참여";
            case LEAVING -> "종료 준비";
            case GONE -> "종료";
        });
        PartitionChanges changes = new PartitionChanges(planned);
        return announced(switch (next) {
            case FENCED, GONE -> changes.fence(member);
            case RUNNING -> changes.unfence(member);
            case LEAVING -> changes.leave(member);
        });
    }

    /** 소식이 끊긴 브로커를 제외 (maybeFenceStaleBroker) */
    private void expireSessions() {
        for (ClusterImage.Member member : List.copyOf(planned.members())) {
            if (!member.fenced() && sessions.silent(member.id())) {
                System.out.printf("[aqua-kafka] 브로커 %d 응답 없음 · 클러스터에서 제외%n", member.id());
                write(announced(new PartitionChanges(planned).fence(member)), new Struct());
                sessions.end(member.id());
            }
        }
    }

    private void balance() {
        write(announced(new PartitionChanges(planned).balance()), new Struct());
    }

    private synchronized CompletableFuture<Struct> allocateProducerIds(Struct request) {
        checkActive();
        ErrorCode problem = checkEpoch(request);
        if (problem != ErrorCode.NONE) {
            return completedFuture(new Struct().error(problem));
        }
        long start = planned.nextProducerId();
        return write(List.of(Kind.PRODUCER_IDS.record(request.only(BROKER_ID, BROKER_EPOCH)
                        .set(NEXT_PRODUCER_ID, start + PRODUCER_ID_BLOCK))),
                new Struct().error(ErrorCode.NONE).set(PRODUCER_ID_START, start)
                        .set(PRODUCER_ID_LEN, PRODUCER_ID_BLOCK));
    }

    private synchronized CompletableFuture<Struct> alterPartition(Struct request) {
        checkActive();
        ErrorCode problem = checkEpoch(request);
        if (problem != ErrorCode.NONE) {
            return completedFuture(new Struct().error(problem));
        }
        Plan plan = new PartitionChanges(planned).alterIsr(request);
        return write(plan.records(), plan.response());
    }

    /** 클라이언트가 토픽을 바꾸는 요청 */
    private synchronized CompletableFuture<Struct> changeTopics(Api api, Struct request) {
        checkActive();
        Plan plan = switch (api) {
            case CREATE_TOPICS -> new TopicCreation(planned, config.defaultPartitions(),
                    config.replication().defaultReplicas(), folder.ignoresCase()).plan(request);
            case CREATE_PARTITIONS -> new PartitionAddition(planned).plan(request);
            case DELETE_TOPICS -> new TopicDeletion(planned).plan(request);
            default -> throw new IllegalArgumentException(api.toString());
        };
        return write(plan.records(), plan.response());
    }

    /** 브로커가 받은 클라이언트의 요청을 그대로 감싼 것 - 응답도 감싸서 (ControllerApis.handleEnvelopeRequest) */
    private CompletableFuture<Struct> forwarded(Struct envelope) {
        RequestHeader header;
        Struct body;
        try {
            ByteBuffer in = envelope.bytes(REQUEST_DATA).duplicate();
            header = RequestHeader.read(in, Spans.NONE);
            if (!FORWARDED.contains(header.api())) {
                return completedFuture(new Struct().error(ErrorCode.INVALID_REQUEST));
            }
            body = Codec.read(header.api().request(), header.version(), in, Spans.NONE);
        } catch (InvalidRequestException e) {
            return completedFuture(new Struct().error(ErrorCode.INVALID_REQUEST));
        }
        return changeTopics(header.api(), body).thenApply(result -> {
            if (result.has(ERROR_CODE)) {
                return result;
            }
            // 전체 길이 4바이트는 빼고
            byte[] framed = header.response(result);
            return new Struct().error(ErrorCode.NONE)
                    .set(RESPONSE_DATA, ByteBuffer.wrap(framed, 4, framed.length - 4).slice());
        });
    }
}
