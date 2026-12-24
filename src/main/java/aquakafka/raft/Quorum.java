package aquakafka.raft;

import static aquakafka.protocol.FieldNames.*;
import static java.util.concurrent.CompletableFuture.completedFuture;

import aquakafka.protocol.Api;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.protocol.Uuids;
import aquakafka.storage.KeyValue;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * 컨트롤러를 투표로 뽑고 __cluster_metadata 로그를 과반수에 복제 (KafkaRaftClient)
 * 리더가 끝에 쓰고 나머지는 읽어 감 - 과반수가 가진 데까지 확정, 확정된 것만 listener 에게
 * 상태는 모두 이 객체의 락 안에서, 다른 브로커의 응답은 락 밖에서 기다림
 */
public final class Quorum implements AutoCloseable {

    public static final String TOPIC = "__cluster_metadata";
    private static final int NOBODY = QuorumState.NOBODY;
    /** 새 기록이 없을 때 리더가 응답을 붙잡는 시간 (MAX_FETCH_WAIT_MS) */
    private static final int FETCH_WAIT = 500;
    private static final int RETRY_MILLIS = 50;
    private static final long STOP_MILLIS = 2000;

    /** 전부 한 스레드에서 차례로 부름 */
    public interface Listener {

        /** 확정된 기록 - 처음 것부터 빠짐없이 */
        void committed(RecordBatch batch) throws IOException;

        /** 지금까지 확정된 기록을 모두 전함 */
        void caughtUp();

        /** 이 브로커가 리더가 됨 - 앞의 기록을 모두 전한 뒤 */
        void elected(int epoch);

        void resigned();
    }

    /** @param directoryId 데이터 폴더의 번호 */
    public record Config(int nodeId, String clusterId, UUID directoryId, List<Voter> voters, QuorumTiming timing) {
    }

    private final Config config;
    private final QuorumTiming timing;
    private final int fetchWait;
    private final PartitionLog log;
    private final QuorumMessages messages;
    private final ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
    private final Peers peers;
    private final Canvass canvass;
    private final Thread mainThread;
    private final Thread listenerThread;

    private volatile boolean running = true;
    private final Term term;
    private final Followers followers = new Followers();
    private final MetadataLog records;
    /** 새 기록이나 확정을 기다리는 읽기 */
    private List<CompletableFuture<Void>> waiting = new ArrayList<>();

    /** @param directory 투표 기록을 둘 곳 */
    public Quorum(Config config, PartitionLog log, Path directory, Listener listener) throws IOException {
        this.config = config;
        this.log = log;
        timing = config.timing;
        // 응답을 기다리다 리더가 없어진 것으로 보지 않게
        fetchWait = Math.min(FETCH_WAIT, timing.fetch() / 4);
        messages = new QuorumMessages(config);
        peers = new Peers(config.nodeId, config.voters, calls);
        canvass = new Canvass(peers, timing.election());
        term = new Term(config, directory, log.lastEpoch(), this::wake);
        records = new MetadataLog(log, followers, this::wake);
        mainThread = new Thread(this::run, "quorum");
        listenerThread = new Thread(new Delivery(log, listener, this::nextStep), "metadata-loader");
    }

    public void start() {
        synchronized (this) {
            term.awaitFirstElection();
        }
        mainThread.start();
        listenerThread.start();
    }

    /** 끄기 전에 - 리더였으면 물러난다고 알려, 나머지가 제한 시간을 기다리지 않고 바로 선거 */
    public void resign() {
        Struct farewell;
        synchronized (this) {
            running = false;
            wake();
            if (!term.leading()) {
                return;
            }
            farewell = messages.end(term.epoch(), followers.byProgress());
            term.leave();
        }
        CompletableFuture<?>[] sent = peers.ids().stream()
                .map(id -> peers.ask(id, Api.END_QUORUM_EPOCH, farewell, timing.election()))
                .toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(sent).completeOnTimeout(null, timing.election(), TimeUnit.MILLISECONDS)
                .exceptionally(e -> null).join();
    }

    @Override
    public void close() {
        synchronized (this) {
            running = false;
            term.leave();
            wake();
        }
        peers.close();
        try {
            mainThread.join(STOP_MILLIS);
            listenerThread.join(STOP_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // 읽는 중에 끊으면 파일이 닫혀 버림 - 접속을 이미 닫아 오래 걸리는 것 없음
        calls.close();
    }

    /** 지금 리더 - 모르면 -1 */
    public synchronized int leader() {
        return term.leader();
    }

    public long endOffset() {
        return log.endOffset();
    }

    /**
     * 끝에 쓰기 - 확정은 나중에 listener 로
     *
     * @param epoch elected 로 받은 값
     * @return 마지막 기록의 오프셋
     */
    public synchronized long append(int epoch, long timestamp, List<KeyValue> records) {
        if (!term.leading() || term.epoch() != epoch) {
            throw new NotLeaderException();
        }
        return write(RecordBatch.of(timestamp, records));
    }

    private long write(RecordBatch batch) {
        try {
            return records.append(batch, term.epoch());
        } catch (IOException e) {
            // 디스크가 고장 난 리더 - 다른 브로커에게 넘김
            term.becomeUnattached(term.epoch());
            throw new UncheckedIOException(e);
        }
    }

    private void wake() {
        List<CompletableFuture<Void>> ready = waiting;
        waiting = new ArrayList<>();
        ready.forEach(one -> one.complete(null));
        notifyAll();
    }

    /** listener 에게 전할 다음 것 */
    private synchronized Delivery.Step nextStep(long delivered, int announced) throws InterruptedException {
        while (true) {
            boolean leading = term.leading();
            if (announced != NOBODY && !(leading && term.epoch() == announced)) {
                return new Delivery.Step.Resigned();
            }
            if (delivered < log.highWatermark()) {
                return new Delivery.Step.Committed();
            }
            if (leading && announced == NOBODY && records.reachedEpoch(delivered)) {
                return new Delivery.Step.Elected(term.epoch());
            }
            if (!running) {
                return new Delivery.Step.Finished();
            }
            wait();
        }
    }

    // ── 역할마다 하는 일 ─────────────────────────────────

    private void run() {
        try {
            while (running) {
                try {
                    switch (role()) {
                        case UNATTACHED -> awaitElection();
                        case FOLLOWER -> followLeader();
                        case LEADER -> keepLeading();
                    }
                } catch (IOException | RuntimeException e) {
                    System.err.println("[aqua-kafka] 컨트롤러 선거 처리 실패: " + e);
                    Thread.sleep(RETRY_MILLIS);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private synchronized Term.Role role() {
        return term.role();
    }

    private static long nanos(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private void awaitElection() throws InterruptedException {
        int epoch;
        synchronized (this) {
            long left = term.untilElection();
            if (term.role() != Term.Role.UNATTACHED || !running) {
                return;
            }
            if (left > 0) {
                TimeUnit.NANOSECONDS.timedWait(this, Math.min(left, nanos(timing.election())));
                return;
            }
            epoch = term.epoch();
        }
        if (!elect(epoch)) {
            synchronized (this) {
                term.electLater();
            }
        }
    }

    /** 이길 수 있는지 먼저 물어봄 - 혼자 끊겼던 브로커가 돌아와 멀쩡한 리더를 밀어내지 않게 (KIP-996) */
    private boolean elect(int epoch) {
        return canvass.wins(voter -> messages.vote(voter, epoch, log, true), this::learnFromVoter)
                && becomeCandidate(epoch)
                && canvass.wins(voter -> messages.vote(voter, epoch + 1, log, false), this::learnFromVoter)
                && becomeLeader(epoch + 1);
    }

    private synchronized boolean learnFromVoter(int epoch, int leader) {
        return term.learnFromVoter(epoch, leader);
    }

    private synchronized boolean becomeCandidate(int epoch) {
        return term.becomeCandidate(epoch);
    }

    private synchronized boolean becomeLeader(int epoch) {
        if (!running || !term.becomeLeader(epoch)) {
            return false;
        }
        records.beginEpoch();
        followers.reset(peers.ids());
        write(RecordBatch.control(System.currentTimeMillis(), LeaderChange.record(config.nodeId, config.voters)));
        return true;
    }

    /** 조용한 투표자에게 내가 리더라고 알림, 과반수가 조용하면 물러남 - 혼자 떨어진 리더가 남지 않게 */
    private void keepLeading() throws InterruptedException {
        List<Integer> silent;
        Struct greeting;
        synchronized (this) {
            if (!term.leading()) {
                return;
            }
            if (followers.reachable(nanos(timing.fetch() * 3L / 2)) < config.voters.size() / 2) {
                System.out.println("[aqua-kafka] 컨트롤러에서 물러남 · 브로커 과반수와 연결 끊김");
                term.becomeUnattached(term.epoch());
                return;
            }
            silent = followers.toGreet(nanos(timing.fetch() / 2));
            greeting = messages.begin(term.epoch());
            if (silent.isEmpty()) {
                wait(Math.max(1, timing.fetch() / 10));
            }
        }
        for (int id : silent) {
            peers.ask(id, Api.BEGIN_QUORUM_EPOCH, greeting, timing.request()).thenAccept(answer ->
                    QuorumMessages.partition(answer).ifPresent(this::learn));
        }
    }

    /** @param answer 임기와 리더가 적힌 응답 */
    private synchronized boolean learn(Struct answer) {
        return term.learn(answer.int32(LEADER_EPOCH), answer.int32(LEADER_ID));
    }

    private void followLeader() throws IOException, InterruptedException {
        Struct request;
        int epoch;
        int leader;
        synchronized (this) {
            if (term.role() != Term.Role.FOLLOWER) {
                return;
            }
            epoch = term.epoch();
            leader = term.leader();
            if (term.leaderSilent()) {
                System.out.printf("[aqua-kafka] 컨트롤러 브로커 %d 응답 없음 · 새로 선출%n", leader);
                term.loseLeader(epoch, leader, 0);
                return;
            }
            request = messages.fetch(epoch, log, fetchWait);
        }
        Struct answer;
        try {
            answer = peers.fetch(leader, request, fetchWait + timing.request());
        } catch (IOException e) {
            Thread.sleep(RETRY_MILLIS);
            return;
        }
        if (!receive(answer, epoch, leader)) {
            Thread.sleep(RETRY_MILLIS);
        }
    }

    /** @return 받아들였으면 true */
    private synchronized boolean receive(Struct answer, int epoch, int leader) throws IOException {
        if (!term.follows(epoch, leader)) {
            // 기다리는 사이에 바뀜 - 옛 리더의 답은 버림
            return true;
        }
        if (answer.int16(ERROR_CODE) != 0) {
            return false;
        }
        Struct result = QuorumMessages.fetched(answer);
        if (result.struct(CURRENT_LEADER).filter(this::learn).isPresent()) {
            return true;
        }
        if (result.int16(ERROR_CODE) != 0) {
            return false;
        }
        term.heard();
        Optional<Struct> diverging = result.struct(DIVERGING_EPOCH);
        if (diverging.isPresent()) {
            records.cut(new PartitionLog.EpochEnd(diverging.get().int32(EPOCH), diverging.get().int64(END_OFFSET)));
            return true;
        }
        records.copy(result.bytes(RECORDS), epoch);
        records.confirm(result.int64(HIGH_WATERMARK));
        return true;
    }

    // ── 다른 브로커의 요청 ───────────────────────────────

    public Struct vote(Struct request) {
        ErrorCode problem = messages.refusal(request);
        if (problem != ErrorCode.NONE) {
            return new Struct().error(problem);
        }
        Struct asked = QuorumMessages.partition(request).orElseThrow();
        synchronized (this) {
            ErrorCode error = asked.int32(CANDIDATE_EPOCH) < term.epoch() ? ErrorCode.FENCED_LEADER_EPOCH
                    : ErrorCode.NONE;
            boolean granted = error == ErrorCode.NONE && term.grant(asked.int32(CANDIDATE_EPOCH),
                    asked.int32(REPLICA_ID), records.covers(asked.int32(LAST_OFFSET_EPOCH), asked.int64(LAST_OFFSET)),
                    asked.bool(PRE_VOTE));
            return messages.response(QuorumMessages.answer(error, term.state()).set(VOTE_GRANTED, granted),
                    term.leader());
        }
    }

    /** 새 리더의 인사 */
    public Struct begin(Struct request) {
        return hear(request, this::learn);
    }

    /** 리더의 작별 - 후보 순서대로 조금씩 늦게 선거 시작 */
    public Struct end(Struct request) {
        return hear(request, asked -> {
            if (term.leading()) {
                return;
            }
            int turn = Math.max(0, asked.structs(PREFERRED_CANDIDATES).stream()
                    .map(one -> one.int32(CANDIDATE_ID)).toList().indexOf(config.nodeId));
            term.loseLeader(asked.int32(LEADER_EPOCH), asked.int32(LEADER_ID),
                    nanos((long) turn * timing.election() / 2));
        });
    }

    /** @param news 지난 임기의 소식이 아닐 때만 */
    private Struct hear(Struct request, Consumer<Struct> news) {
        ErrorCode problem = messages.refusal(request);
        if (problem != ErrorCode.NONE) {
            return new Struct().error(problem);
        }
        Struct asked = QuorumMessages.partition(request).orElseThrow();
        synchronized (this) {
            boolean old = asked.int32(LEADER_EPOCH) < term.epoch();
            if (!old) {
                news.accept(asked);
            }
            return messages.response(QuorumMessages.answer(
                    old ? ErrorCode.FENCED_LEADER_EPOCH : ErrorCode.NONE, term.state()), term.leader());
        }
    }

    /** 메타데이터 로그를 읽는 Fetch 인지 - 메시지를 읽는 것과 같은 요청 */
    public static boolean asksMetadata(Struct fetch) {
        List<Struct> topics = fetch.structs(TOPICS);
        return topics.size() == 1 && topics.getFirst().uuid(TOPIC_ID).equals(Uuids.METADATA)
                && topics.getFirst().structs(PARTITIONS).size() == 1;
    }

    /** 다른 브로커가 메타데이터 로그를 읽어 감 - 새 기록도 확정도 없으면 잠시 붙잡음 */
    public CompletableFuture<Struct> fetch(Struct request) {
        if (messages.otherCluster(request)) {
            return completedFuture(new Struct().error(ErrorCode.INCONSISTENT_CLUSTER_ID));
        }
        int fetcher = QuorumMessages.fetcher(request);
        Struct asked = QuorumMessages.partition(request).orElseThrow();
        CompletableFuture<Void> ready = new CompletableFuture<>();
        synchronized (this) {
            Optional<Struct> news = news(fetcher, asked);
            if (news.isPresent()) {
                return completedFuture(messages.fetchResponse(news.get(), term.leader()));
            }
            waiting.add(ready);
        }
        return ready.completeOnTimeout(null, request.int32(MAX_WAIT_MS), TimeUnit.MILLISECONDS)
                .thenApplyAsync(done -> {
                    synchronized (this) {
                        waiting.remove(ready);
                        return messages.fetchResponse(news(fetcher, asked)
                                .orElseGet(() -> QuorumMessages.noRecords(log)), term.leader());
                    }
                }, calls);
    }

    /** 붙잡지 않고 바로 답할 것 - 새 기록이나 확정, 아니면 거절 */
    private Optional<Struct> news(int fetcher, Struct asked) {
        int epoch = asked.int32(CURRENT_LEADER_EPOCH);
        if (epoch < term.epoch()) {
            return Optional.of(QuorumMessages.refusedFetch(ErrorCode.FENCED_LEADER_EPOCH, term.state()));
        }
        if (epoch > term.epoch()) {
            return Optional.of(QuorumMessages.refusedFetch(ErrorCode.UNKNOWN_LEADER_EPOCH, term.state()));
        }
        if (!term.leading()) {
            return Optional.of(QuorumMessages.refusedFetch(ErrorCode.NOT_LEADER_OR_FOLLOWER, term.state()));
        }
        try {
            return records.read(fetcher, asked);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
