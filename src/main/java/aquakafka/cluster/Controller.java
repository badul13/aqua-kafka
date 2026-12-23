package aquakafka.cluster;

import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.cluster.MetadataRecords.Kind;
import aquakafka.protocol.Api;
import aquakafka.protocol.Codec;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.InvalidRequestException;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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

    /** 확정된 모습을 받을 곳 - 한 스레드에서 차례로 */
    public interface Publisher {

        /** @param offset 여기까지 반영된 모습 */
        void publish(ClusterImage image, long offset);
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

    /** 여기부터는 일하는 동안만 - 이 객체의 락 안에서 */
    private int term = INACTIVE;
    /** 아직 확정되지 않은 것까지 반영한 모습 - 다음 요청은 이 위에서 판단 */
    private ClusterImage planned;
    /** 브로커마다 마지막 소식 */
    private final Map<Integer, Long> contacts = new HashMap<>();
    private final Deque<Reply> replies = new ArrayDeque<>();

    /** @param log __cluster_metadata 의 로그 */
    public Controller(ClusterConfig config, DataFolder folder, PartitionLog log, Path directory, Publisher publisher)
            throws IOException {
        this.config = config;
        this.folder = folder;
        this.publisher = publisher;
        quorum = new Quorum(new Quorum.Config(config.nodeId(), folder.clusterId(), folder.directoryId(),
                config.voters(), config.quorum()), log, directory, this);
        timer = BackgroundTimer.create("controller-sessions");
    }

    public void start() {
        quorum.start();
        long period = Math.max(1, config.sessionTimeout() / SESSION_CHECKS);
        timer.scheduleWithFixedDelay(this::expireSessions, period, period, TimeUnit.MILLISECONDS);
    }

    /** 끄기 전에 - 일하던 중이면 다음 컨트롤러를 바로 뽑게 */
    public void leave() {
        quorum.resign();
    }

    @Override
    public void close() {
        timer.shutdownNow();
        quorum.close();
    }

    /** 지금 일하는 컨트롤러 - 모르면 -1 */
    public int leader() {
        return quorum.leader();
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
        image = image.with(batch);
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
        contacts.clear();
        // 새 컨트롤러는 누가 언제 소식을 보냈는지 모름 - 지금부터 다시
        planned.members().stream().filter(member -> !member.fenced()).forEach(member -> touch(member.id()));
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
        DataFolder.OldMetadata old = folder.old();
        if (old == null) {
            return;
        }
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
                .set("BrokerId", config.nodeId()).set("NextProducerId",
                        Math.max(old.producerIdLimit(), planned.nextProducerId())))), new Struct())
                .thenAccept(done -> {
                    try {
                        if (!done.has("ErrorCode")) {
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

    private void touch(int broker) {
        contacts.put(broker, System.nanoTime());
    }

    private boolean silent(int broker) {
        Long contact = contacts.get(broker);
        return contact == null
                || System.nanoTime() - contact > TimeUnit.MILLISECONDS.toNanos(config.sessionTimeout());
    }

    /** 브로커를 켤 때마다 (ClusterControlManager.registerBroker) */
    private synchronized CompletableFuture<Struct> register(Struct request) {
        checkActive();
        if (!request.string("ClusterId").equals(folder.clusterId())) {
            return completedFuture(new Struct().error(ErrorCode.INCONSISTENT_CLUSTER_ID));
        }
        int id = request.int32("BrokerId");
        UUID incarnation = request.uuid("IncarnationId");
        ClusterImage.Member before = planned.member(id);
        // 이 브로커 자신이면 앞의 것은 확실히 꺼짐 - 데이터 폴더를 한 번에 하나만 쓰므로
        if (before != null && !before.incarnation().equals(incarnation) && !before.leaving() && !silent(id)
                && id != config.nodeId()) {
            return completedFuture(new Struct().error(ErrorCode.DUPLICATE_BROKER_REGISTRATION));
        }
        contacts.remove(id);
        long epoch = quorum.endOffset();
        List<Struct> endpoints = request.structs("Listeners").stream()
                .map(one -> one.only("Name", "Host", "Port", "SecurityProtocol")).toList();
        if (endpoints.isEmpty()) {
            return completedFuture(new Struct().error(ErrorCode.INVALID_REQUEST));
        }
        return write(List.of(Kind.REGISTER_BROKER.record(new Struct().set("BrokerId", id)
                        .set("IncarnationId", incarnation).set("BrokerEpoch", epoch).set("EndPoints", endpoints)
                        .set("Fenced", true))),
                new Struct().error(ErrorCode.NONE).set("BrokerEpoch", epoch));
    }

    /** @return 이 등록의 요청이 아니면 거절할 코드 */
    private ErrorCode checkEpoch(Struct request) {
        ClusterImage.Member member = planned.member(request.int32("BrokerId"));
        return member == null ? ErrorCode.BROKER_ID_NOT_REGISTERED
                : member.epoch() != request.int64("BrokerEpoch") ? ErrorCode.STALE_BROKER_EPOCH : null;
    }

    /** 살아 있다는 소식 - 자기 등록까지 따라온 브로커는 켜진 것으로 (processBrokerHeartbeat) */
    private synchronized CompletableFuture<Struct> heartbeat(Struct request) {
        checkActive();
        ErrorCode problem = checkEpoch(request);
        if (problem != null) {
            return completedFuture(new Struct().error(problem));
        }
        ClusterImage.Member member = planned.member(request.int32("BrokerId"));
        touch(member.id());
        boolean caughtUp = request.int64("CurrentMetadataOffset") >= member.epoch();
        boolean leave = request.bool("WantShutDown");
        boolean fence = leave || request.bool("WantFence") || member.fenced() && !caughtUp;
        Struct response = new Struct().error(ErrorCode.NONE).set("IsCaughtUp", caughtUp).set("IsFenced", fence)
                .set("ShouldShutDown", leave);
        if (leave) {
            contacts.remove(member.id());
        }
        if (fence == member.fenced()) {
            return completedFuture(response);
        }
        System.out.printf("[aqua-kafka] 브로커 %d %s%n", member.id(), fence ? "종료" : "참여");
        return write(List.of(fenced(member, fence)), response);
    }

    private static KeyValue fenced(ClusterImage.Member member, boolean fenced) {
        return Kind.BROKER_REGISTRATION_CHANGE.record(new Struct().set("BrokerId", member.id())
                .set("BrokerEpoch", member.epoch())
                .set("Fenced", fenced ? MetadataRecords.ON : MetadataRecords.OFF));
    }

    /** 소식이 끊긴 브로커를 제외 (maybeFenceStaleBroker) */
    private synchronized void expireSessions() {
        try {
            if (term == INACTIVE) {
                return;
            }
            for (ClusterImage.Member member : List.copyOf(planned.members())) {
                if (!member.fenced() && silent(member.id())) {
                    System.out.printf("[aqua-kafka] 브로커 %d 응답 없음 · 클러스터에서 제외%n", member.id());
                    write(List.of(fenced(member, true)), new Struct());
                }
            }
        } catch (NotLeaderException e) {
            // 그 사이에 물러남 - 새 컨트롤러가 처리
        } catch (RuntimeException e) {
            System.err.println("[aqua-kafka] 브로커 확인 실패: " + e);
        }
    }

    private synchronized CompletableFuture<Struct> allocateProducerIds(Struct request) {
        checkActive();
        ErrorCode problem = checkEpoch(request);
        if (problem != null) {
            return completedFuture(new Struct().error(problem));
        }
        long start = planned.nextProducerId();
        return write(List.of(Kind.PRODUCER_IDS.record(request.only("BrokerId", "BrokerEpoch")
                        .set("NextProducerId", start + PRODUCER_ID_BLOCK))),
                new Struct().error(ErrorCode.NONE).set("ProducerIdStart", start)
                        .set("ProducerIdLen", PRODUCER_ID_BLOCK));
    }

    private synchronized CompletableFuture<Struct> alterPartition(Struct request) {
        checkActive();
        ErrorCode problem = checkEpoch(request);
        if (problem != null) {
            return completedFuture(new Struct().error(problem));
        }
        PartitionChanges.Plan plan = new PartitionChanges(planned).alterIsr(request);
        return write(plan.records(), plan.response());
    }

    private synchronized CompletableFuture<Struct> createTopics(Struct request) {
        checkActive();
        TopicCreation.Plan plan = new TopicCreation(planned, config.defaultPartitions(),
                config.replication().defaultReplicas(), folder.ignoresCase()).plan(request);
        return write(plan.records(), plan.response());
    }

    /** 브로커가 받은 클라이언트의 요청을 그대로 감싼 것 - 응답도 감싸서 (ControllerApis.handleEnvelopeRequest) */
    private CompletableFuture<Struct> forwarded(Struct envelope) {
        RequestHeader header;
        Struct body;
        try {
            ByteBuffer in = envelope.bytes("RequestData").duplicate();
            header = RequestHeader.read(in, Spans.NONE);
            if (header.api() != Api.CREATE_TOPICS) {
                return completedFuture(new Struct().error(ErrorCode.INVALID_REQUEST));
            }
            body = Codec.read(header.api().request(), header.version(), in, Spans.NONE);
        } catch (InvalidRequestException e) {
            return completedFuture(new Struct().error(ErrorCode.INVALID_REQUEST));
        }
        return createTopics(body).thenApply(result -> {
            if (result.has("ErrorCode")) {
                return result;
            }
            // 전체 길이 4바이트는 빼고
            byte[] framed = header.response(result);
            return new Struct().error(ErrorCode.NONE)
                    .set("ResponseData", ByteBuffer.wrap(framed, 4, framed.length - 4).slice());
        });
    }
}
