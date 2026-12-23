package aquakafka.raft;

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
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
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

    private enum Role {
        /** 리더를 모름 - 때가 되면 선거를 시작 */
        UNATTACHED, FOLLOWER, LEADER
    }

    private final Config config;
    private final QuorumTiming timing;
    private final int fetchWait;
    private final PartitionLog log;
    private final Path directory;
    private final QuorumMessages messages;
    private final ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
    private final Peers peers;
    private final Canvass canvass;
    private final Thread mainThread;
    private final Thread listenerThread;

    private volatile boolean running = true;
    private Role role = Role.UNATTACHED;
    private QuorumState state;
    /** 선거를 시작할 시각 - 리더를 모를 때 */
    private long electionAt;
    /** 리더의 마지막 응답 - 따라가는 동안 */
    private long heardAt;
    /** 이번 임기의 첫 기록 - 리더인 동안 */
    private long epochStart;
    /** 응답이 끊겼거나 물러난 리더 - 아직 모르는 브로커가 이번 임기의 리더로 알려 줘도 믿지 않음 */
    private int lost = NOBODY;
    private final Followers followers = new Followers();
    /** 새 기록이나 확정을 기다리는 읽기 */
    private List<CompletableFuture<Void>> waiting = new ArrayList<>();

    /** @param directory 투표 기록을 둘 곳 */
    public Quorum(Config config, PartitionLog log, Path directory, Listener listener) throws IOException {
        this.config = config;
        this.log = log;
        this.directory = directory;
        timing = config.timing;
        // 응답을 기다리다 리더가 없어진 것으로 보지 않게
        fetchWait = Math.min(FETCH_WAIT, timing.fetch() / 4);
        messages = new QuorumMessages(config);
        peers = new Peers(config.nodeId, config.voters, calls);
        canvass = new Canvass(peers, timing.election());
        // 껐다 켜면 누가 리더인지부터 다시
        state = QuorumState.load(directory).leaderless();
        // 마지막 기록보다 앞선 선거로 돌아가지 않게 - 투표 기록 파일만 지워진 경우
        if (state.epoch() < log.lastEpoch()) {
            state = state.with(log.lastEpoch(), NOBODY);
        }
        log.highWatermark(0);
        mainThread = new Thread(this::run, "quorum");
        listenerThread = new Thread(new Delivery(log, listener, this::nextStep), "metadata-loader");
    }

    public void start() {
        synchronized (this) {
            // 혼자면 물어볼 곳이 없음
            electionAt = peers.ids().isEmpty() ? System.nanoTime() : randomElection();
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
            if (role != Role.LEADER) {
                return;
            }
            farewell = messages.end(state.epoch(), followers.byProgress());
            role = Role.UNATTACHED;
            state = state.leaderless();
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
            role = Role.UNATTACHED;
            wake();
        }
        peers.close();
        try {
            mainThread.join(STOP_MILLIS);
            listenerThread.join(STOP_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        calls.shutdownNow();
    }

    /** 지금 리더 - 모르면 -1 */
    public synchronized int leader() {
        return state.leader();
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
        if (role != Role.LEADER || state.epoch() != epoch) {
            throw new NotLeaderException();
        }
        return write(RecordBatch.of(timestamp, records));
    }

    /** 디스크까지 쓴 뒤에 내 몫의 한 표로 셈 */
    private long write(RecordBatch batch) {
        try {
            long next = log.appendOwn(batch, state.epoch()).baseOffset() + batch.count();
            log.flush();
            commit();
            wake();
            return next - 1;
        } catch (IOException e) {
            // 디스크가 고장 난 리더 - 다른 브로커에게 넘김
            becomeUnattached(state.epoch(), randomElection());
            throw new UncheckedIOException(e);
        }
    }

    /** 과반수가 가진 데까지 확정 - 이번 임기의 기록이 하나는 들어가야 앞선 임기의 것도 함께 확정 */
    private void commit() {
        long majority = followers.majority(log.endOffset());
        if (majority > epochStart) {
            confirm(majority);
        }
    }

    /** 앞으로만 - 막 뽑힌 리더는 아직 나보다 덜 확정했을 수 있음 */
    private void confirm(long offset) {
        long next = Math.min(offset, log.endOffset());
        if (next > log.highWatermark()) {
            log.highWatermark(next);
            wake();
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
            boolean leading = role == Role.LEADER;
            if (announced != NOBODY && !(leading && state.epoch() == announced)) {
                return new Delivery.Step.Resigned();
            }
            if (delivered < log.highWatermark()) {
                return new Delivery.Step.Committed();
            }
            if (leading && announced == NOBODY && delivered > epochStart) {
                return new Delivery.Step.Elected(state.epoch());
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

    private synchronized Role role() {
        return role;
    }

    private long randomElection() {
        return System.nanoTime() + nanos(timing.election() + ThreadLocalRandom.current().nextInt(timing.election()));
    }

    private static long nanos(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private void awaitElection() throws InterruptedException {
        int epoch;
        synchronized (this) {
            long left = electionAt - System.nanoTime();
            if (role != Role.UNATTACHED || !running) {
                return;
            }
            if (left > 0) {
                TimeUnit.NANOSECONDS.timedWait(this, Math.min(left, nanos(timing.election())));
                return;
            }
            epoch = state.epoch();
        }
        if (!elect(epoch)) {
            synchronized (this) {
                if (role == Role.UNATTACHED) {
                    // 표가 갈린 후보들이 또 동시에 시작하지 않게
                    electionAt = System.nanoTime() + nanos(1 + ThreadLocalRandom.current().nextInt(timing.election()));
                }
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

    /** 조용한 투표자에게 내가 리더라고 알림, 과반수가 조용하면 물러남 - 혼자 떨어진 리더가 남지 않게 */
    private void keepLeading() throws InterruptedException {
        List<Integer> silent;
        Struct greeting;
        synchronized (this) {
            if (role != Role.LEADER) {
                return;
            }
            if (followers.reachable(nanos(timing.fetch() * 3L / 2)) < config.voters.size() / 2) {
                System.out.println("[aqua-kafka] 컨트롤러에서 물러남 · 브로커 과반수와 연결 끊김");
                becomeUnattached(state.epoch(), randomElection());
                return;
            }
            silent = followers.toGreet(nanos(timing.fetch() / 2));
            greeting = messages.begin(state.epoch());
            if (silent.isEmpty()) {
                wait(Math.max(1, timing.fetch() / 10));
            }
        }
        for (int id : silent) {
            peers.ask(id, Api.BEGIN_QUORUM_EPOCH, greeting, timing.request()).thenAccept(answer -> {
                Struct result = QuorumMessages.partition(answer);
                if (result != null) {
                    learn(result.int32("LeaderEpoch"), result.int32("LeaderId"));
                }
            });
        }
    }

    private void followLeader() throws IOException, InterruptedException {
        Struct request;
        int epoch;
        int leader;
        synchronized (this) {
            if (role != Role.FOLLOWER) {
                return;
            }
            epoch = state.epoch();
            leader = state.leader();
            if (System.nanoTime() - heardAt > patience()) {
                System.out.printf("[aqua-kafka] 컨트롤러 브로커 %d 응답 없음 · 새로 선출%n", leader);
                becomeUnattached(epoch, System.nanoTime());
                lost = leader;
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

    /** 응답 없는 리더를 기다리는 시간 - 여럿이 동시에 후보가 되면 표가 갈려, 번호마다 조금씩 다르게 */
    private long patience() {
        int turn = config.voters.stream().map(Voter::id).sorted().toList().indexOf(config.nodeId);
        return nanos(timing.fetch() + (long) timing.election() * turn / config.voters.size() / 2);
    }

    /** @return 받아들였으면 true */
    private synchronized boolean receive(Struct answer, int epoch, int leader) throws IOException {
        if (role != Role.FOLLOWER || state.epoch() != epoch || state.leader() != leader) {
            // 기다리는 사이에 바뀜 - 옛 리더의 답은 버림
            return true;
        }
        if (answer.int16("ErrorCode") != 0) {
            return false;
        }
        Struct result = QuorumMessages.fetched(answer);
        Struct current = result.struct("CurrentLeader");
        if (current != null && learn(current.int32("LeaderEpoch"), current.int32("LeaderId"))) {
            return true;
        }
        if (result.int16("ErrorCode") != 0) {
            return false;
        }
        heardAt = System.nanoTime();
        Struct diverging = result.struct("DivergingEpoch");
        if (diverging != null) {
            cut(diverging.int32("Epoch"), diverging.int64("EndOffset"));
            return true;
        }
        ByteBuffer records = result.records("Records");
        if (records != null && records.hasRemaining()) {
            log.appendCopied(records);
            log.flush();
        }
        confirm(result.int64("HighWatermark"));
        return true;
    }

    /** 리더에 없는 끝을 버림 - 확정되지 않은 기록뿐이라 안전 */
    private void cut(int epoch, long endOffset) throws IOException {
        PartitionLog.EpochEnd mine = log.endOf(epoch);
        long offset = mine.known() ? Math.min(endOffset, mine.offset()) : endOffset;
        if (offset < log.highWatermark()) {
            throw new IllegalStateException("확정된 기록까지 어긋남 - " + offset + " < " + log.highWatermark());
        }
        log.truncateTo(offset);
        log.flush();
    }

    // ── 역할 바꾸기 ──────────────────────────────────────

    /**
     * 남의 응답이나 요청에서 본 임기와 리더
     *
     * @return 내가 알던 것과 달라졌으면 true
     */
    private synchronized boolean learn(int epoch, int leader) {
        boolean known = epoch < state.epoch() || epoch == state.epoch()
                && (leader == NOBODY || leader == state.leader() || role == Role.LEADER);
        if (known) {
            return false;
        }
        if (leader == NOBODY || leader == config.nodeId) {
            becomeUnattached(epoch, randomElection());
        } else {
            becomeFollower(epoch, leader);
        }
        return true;
    }

    private synchronized boolean learnFromVoter(int epoch, int leader) {
        return !(epoch == state.epoch() && leader == lost) && learn(epoch, leader);
    }

    private void becomeUnattached(int epoch, long electionAt) {
        role = Role.UNATTACHED;
        this.electionAt = electionAt;
        save(state.with(epoch, NOBODY));
        wake();
    }

    private void becomeFollower(int epoch, int leader) {
        role = Role.FOLLOWER;
        lost = NOBODY;
        heardAt = System.nanoTime();
        save(state.with(epoch, leader));
        System.out.printf("[aqua-kafka] 컨트롤러는 브로커 %d · %d번째 임기%n", leader, epoch);
        wake();
    }

    /**
     * 새 임기를 열고 자신에게 투표
     *
     * @return 그 사이에 임기나 리더가 바뀌었으면 false
     */
    private synchronized boolean becomeCandidate(int epoch) {
        if (role != Role.UNATTACHED || state.epoch() != epoch) {
            return false;
        }
        save(new QuorumState(epoch + 1, NOBODY, config.nodeId));
        return true;
    }

    /** @return 그 사이에 임기나 리더가 바뀌었으면 false */
    private synchronized boolean becomeLeader(int epoch) {
        if (role != Role.UNATTACHED || state.epoch() != epoch || !running) {
            return false;
        }
        role = Role.LEADER;
        state = state.with(epoch, config.nodeId);
        epochStart = log.endOffset();
        followers.reset(peers.ids());
        System.out.printf("[aqua-kafka] 컨트롤러로 선출 · %d번째 임기%n", epoch);
        write(RecordBatch.control(System.currentTimeMillis(), LeaderChange.record(config.nodeId, config.voters)));
        return true;
    }

    /** 답하기 전에 디스크로 - 껐다 켜서 같은 임기에 다른 표를 주지 않게 */
    private void save(QuorumState next) {
        if (next.equals(state)) {
            return;
        }
        try {
            next.save(directory);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        state = next;
    }

    // ── 다른 브로커의 요청 ───────────────────────────────

    public Struct vote(Struct request) {
        ErrorCode problem = messages.refusal(request);
        if (problem != null) {
            return new Struct().error(problem);
        }
        Struct asked = QuorumMessages.partition(request);
        synchronized (this) {
            ErrorCode error = asked.int32("ReplicaEpoch") < state.epoch() ? ErrorCode.FENCED_LEADER_EPOCH
                    : ErrorCode.NONE;
            boolean granted = error == ErrorCode.NONE && grant(asked);
            return messages.response(QuorumMessages.answer(error, state).set("VoteGranted", granted), state.leader());
        }
    }

    private boolean grant(Struct asked) {
        int epoch = asked.int32("ReplicaEpoch");
        int candidate = asked.int32("ReplicaId");
        if (epoch > state.epoch()) {
            becomeUnattached(epoch, randomElection());
        }
        int lastEpoch = asked.int32("LastOffsetEpoch");
        int myLastEpoch = QuorumMessages.lastEpoch(log);
        boolean upToDate = lastEpoch > myLastEpoch
                || lastEpoch == myLastEpoch && asked.int64("LastOffset") >= log.endOffset();
        if (role != Role.UNATTACHED || !upToDate) {
            return false;
        }
        if (asked.bool("PreVote")) {
            return true;
        }
        if (state.voted() != NOBODY && state.voted() != candidate) {
            return false;
        }
        save(new QuorumState(epoch, NOBODY, candidate));
        electionAt = randomElection();
        return true;
    }

    /** 새 리더의 인사 */
    public Struct begin(Struct request) {
        return hear(request, asked -> learn(asked.int32("LeaderEpoch"), asked.int32("LeaderId")));
    }

    /** 리더의 작별 - 후보 순서대로 조금씩 늦게 선거 시작 */
    public Struct end(Struct request) {
        return hear(request, asked -> {
            if (role == Role.LEADER) {
                return;
            }
            int turn = Math.max(0, asked.structs("PreferredCandidates").stream()
                    .map(one -> one.int32("CandidateId")).toList().indexOf(config.nodeId));
            becomeUnattached(asked.int32("LeaderEpoch"),
                    System.nanoTime() + nanos((long) turn * timing.election() / 2));
            lost = asked.int32("LeaderId");
        });
    }

    /** @param news 지난 임기의 소식이 아닐 때만 */
    private Struct hear(Struct request, Consumer<Struct> news) {
        ErrorCode problem = messages.refusal(request);
        if (problem != null) {
            return new Struct().error(problem);
        }
        Struct asked = QuorumMessages.partition(request);
        synchronized (this) {
            boolean old = asked.int32("LeaderEpoch") < state.epoch();
            if (!old) {
                news.accept(asked);
            }
            return messages.response(QuorumMessages.answer(
                    old ? ErrorCode.FENCED_LEADER_EPOCH : ErrorCode.NONE, state), state.leader());
        }
    }

    /** 메타데이터 로그를 읽는 Fetch 인지 - 메시지를 읽는 것과 같은 요청 */
    public static boolean asksMetadata(Struct fetch) {
        List<Struct> topics = fetch.structs("Topics");
        return topics.size() == 1 && topics.getFirst().uuid("TopicId").equals(Uuids.METADATA)
                && topics.getFirst().structs("Partitions").size() == 1;
    }

    /** 다른 브로커가 메타데이터 로그를 읽어 감 - 새 기록도 확정도 없으면 잠시 붙잡음 */
    public CompletableFuture<Struct> fetch(Struct request) {
        if (messages.otherCluster(request)) {
            return completedFuture(new Struct().error(ErrorCode.INCONSISTENT_CLUSTER_ID));
        }
        int fetcher = QuorumMessages.fetcher(request);
        Struct asked = QuorumMessages.partition(request);
        CompletableFuture<Void> ready = new CompletableFuture<>();
        synchronized (this) {
            Struct news = news(fetcher, asked);
            if (news != null) {
                return completedFuture(messages.fetchResponse(news, state.leader()));
            }
            waiting.add(ready);
        }
        return ready.completeOnTimeout(null, request.int32("MaxWaitMs"), TimeUnit.MILLISECONDS)
                .thenApplyAsync(done -> {
                    synchronized (this) {
                        waiting.remove(ready);
                        Struct news = news(fetcher, asked);
                        return messages.fetchResponse(news != null ? news : QuorumMessages.noRecords(log),
                                state.leader());
                    }
                }, calls);
    }

    /** @return 알려 줄 새 소식이 없으면 null */
    private Struct news(int fetcher, Struct asked) {
        int epoch = asked.int32("CurrentLeaderEpoch");
        if (role != Role.LEADER || epoch != state.epoch()) {
            return QuorumMessages.refusedFetch(epoch < state.epoch() ? ErrorCode.FENCED_LEADER_EPOCH
                    : epoch > state.epoch() ? ErrorCode.UNKNOWN_LEADER_EPOCH : ErrorCode.NOT_LEADER_OR_FOLLOWER, state);
        }
        long offset = asked.int64("FetchOffset");
        PartitionLog.EpochEnd shared = shared(asked.int32("LastFetchedEpoch"), offset);
        if (shared != null) {
            return QuorumMessages.diverging(log, shared);
        }
        if (followers.fetched(fetcher, offset)) {
            commit();
        }
        if (offset >= log.endOffset() && asked.int64("HighWatermark") >= log.highWatermark()) {
            return null;
        }
        try {
            return QuorumMessages.records(log, log.read(offset, asked.int32("PartitionMaxBytes"), true).records());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** @return 읽어 가는 쪽의 끝이 내 로그에 없으면 같은 데까지, 이어지면 null */
    private PartitionLog.EpochEnd shared(int lastEpoch, long offset) {
        if (offset == 0) {
            return null;
        }
        PartitionLog.EpochEnd end = log.endOf(lastEpoch);
        if (!end.known()) {
            return new PartitionLog.EpochEnd(log.lastEpoch(), log.endOffset());
        }
        return end.epoch() == lastEpoch && end.offset() >= offset ? null : end;
    }
}
