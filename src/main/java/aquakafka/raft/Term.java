package aquakafka.raft;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 지금 몇 번째 임기이고 누가 리더인지, 거기서 이 브로커가 맡은 역할 (QuorumState)
 * 락은 없음 - Quorum 의 락 안에서만 사용
 */
final class Term {

    enum Role {
        /** 리더를 모름 - 때가 되면 선거를 시작 */
        UNATTACHED, FOLLOWER, LEADER
    }

    private static final int NOBODY = QuorumState.NOBODY;

    private final int nodeId;
    private final List<Integer> voters;
    private final QuorumTiming timing;
    private final Path directory;
    private final Runnable changed;
    private Role role = Role.UNATTACHED;
    private QuorumState state;
    /** 선거를 시작할 시각 - 리더를 모를 때 */
    private long electionAt;
    /** 리더의 마지막 응답 - 따라가는 동안 */
    private long heardAt;
    /** 응답이 끊겼거나 물러난 리더 - 아직 모르는 브로커가 이번 임기의 리더로 알려 줘도 믿지 않음 */
    private int lost = NOBODY;

    /**
     * 껐다 켜면 누가 리더인지부터 다시
     *
     * @param directory 투표 기록을 둘 곳
     * @param lastEpoch 마지막 기록의 임기 - 투표 기록 파일만 지워졌어도 이보다 앞선 선거로 돌아가지 않게
     * @param changed   따르던 리더가 바뀌거나 없어질 때마다
     */
    Term(Quorum.Config config, Path directory, int lastEpoch, Runnable changed) throws IOException {
        nodeId = config.nodeId();
        voters = config.voters().stream().map(Voter::id).sorted().toList();
        timing = config.timing();
        this.directory = directory;
        this.changed = changed;
        QuorumState saved = QuorumState.load(directory).leaderless();
        state = saved.epoch() < lastEpoch ? saved.with(lastEpoch, NOBODY) : saved;
    }

    Role role() {
        return role;
    }

    boolean leading() {
        return role == Role.LEADER;
    }

    QuorumState state() {
        return state;
    }

    int epoch() {
        return state.epoch();
    }

    /** 모르면 -1 */
    int leader() {
        return state.leader();
    }

    /** 아직 이 임기의 이 리더를 따라가는 중인지 */
    boolean follows(int epoch, int leader) {
        return role == Role.FOLLOWER && epoch == state.epoch() && leader == state.leader();
    }

    // ── 시간 ─────────────────────────────────────────────

    /** 켠 직후 - 이미 뽑힌 리더가 있으면 그 소식을 기다림, 혼자면 물어볼 곳이 없음 */
    void awaitFirstElection() {
        electIn(voters.size() == 1 ? 0 : electionDelay());
    }

    /** 선거에서 짐 - 표가 갈린 후보들이 또 동시에 시작하지 않게 */
    void electLater() {
        electIn(TimeUnit.MILLISECONDS.toNanos(1 + random()));
    }

    private void electIn(long nanos) {
        electionAt = System.nanoTime() + nanos;
    }

    /** 선거를 시작할 때까지 - 지났으면 0 이하 */
    long untilElection() {
        return electionAt - System.nanoTime();
    }

    private long electionDelay() {
        return TimeUnit.MILLISECONDS.toNanos(timing.election() + random());
    }

    private int random() {
        return ThreadLocalRandom.current().nextInt(timing.election());
    }

    void heard() {
        heardAt = System.nanoTime();
    }

    /** 응답 없는 리더를 더 기다리지 않음 - 여럿이 동시에 후보가 되면 표가 갈려, 번호마다 조금씩 다르게 */
    boolean leaderSilent() {
        long turn = (long) timing.election() * voters.indexOf(nodeId) / voters.size() / 2;
        return System.nanoTime() - heardAt > TimeUnit.MILLISECONDS.toNanos(timing.fetch() + turn);
    }

    // ── 역할 바꾸기 ──────────────────────────────────────

    /**
     * 남의 응답이나 요청에서 본 임기와 리더
     *
     * @return 내가 알던 것과 달라졌으면 true
     */
    boolean learn(int epoch, int leader) {
        boolean known = epoch < state.epoch() || epoch == state.epoch()
                && (leader == NOBODY || leader == state.leader() || leading());
        if (known) {
            return false;
        }
        if (leader == NOBODY || leader == nodeId) {
            becomeUnattached(epoch);
        } else {
            becomeFollower(epoch, leader);
        }
        return true;
    }

    /** 다른 투표자의 말 - 잃어버린 리더를 다시 알려 주면 무시 */
    boolean learnFromVoter(int epoch, int leader) {
        return !(epoch == state.epoch() && leader == lost) && learn(epoch, leader);
    }

    void becomeUnattached(int epoch) {
        becomeUnattached(epoch, electionDelay());
    }

    /** @param delay 선거를 시작할 때까지 (나노초) */
    private void becomeUnattached(int epoch, long delay) {
        role = Role.UNATTACHED;
        electIn(delay);
        save(state.with(epoch, NOBODY));
        changed.run();
    }

    /**
     * 리더의 응답이 끊겼거나 리더가 물러남
     *
     * @param delay 선거를 시작할 때까지 (나노초)
     */
    void loseLeader(int epoch, int leader, long delay) {
        becomeUnattached(epoch, delay);
        lost = leader;
    }

    private void becomeFollower(int epoch, int leader) {
        role = Role.FOLLOWER;
        lost = NOBODY;
        heard();
        save(state.with(epoch, leader));
        System.out.printf("[aqua-kafka] 컨트롤러는 브로커 %d · %d번째 임기%n", leader, epoch);
        changed.run();
    }

    /**
     * 새 임기를 열고 자신에게 투표
     *
     * @return 그 사이에 임기나 리더가 바뀌었으면 false
     */
    boolean becomeCandidate(int epoch) {
        if (role != Role.UNATTACHED || state.epoch() != epoch) {
            return false;
        }
        save(new QuorumState(epoch + 1, NOBODY, nodeId));
        return true;
    }

    /** @return 그 사이에 임기나 리더가 바뀌었으면 false */
    boolean becomeLeader(int epoch) {
        if (role != Role.UNATTACHED || state.epoch() != epoch) {
            return false;
        }
        role = Role.LEADER;
        state = state.with(epoch, nodeId);
        System.out.printf("[aqua-kafka] 컨트롤러로 선출 · %d번째 임기%n", epoch);
        return true;
    }

    /** 끄는 중 - 저장된 투표 기록은 그대로 */
    void leave() {
        role = Role.UNATTACHED;
        state = state.leaderless();
    }

    /**
     * 후보에게 표를 줄지
     *
     * @param upToDate  후보의 기록이 내 것만큼은 있음
     * @param rehearsal 이길 수 있는지만 물음 - 표를 쓰지 않음
     */
    boolean grant(int epoch, int candidate, boolean upToDate, boolean rehearsal) {
        if (epoch > state.epoch()) {
            becomeUnattached(epoch);
        }
        if (role != Role.UNATTACHED || !upToDate) {
            return false;
        }
        if (rehearsal) {
            return true;
        }
        if (state.voted() != NOBODY && state.voted() != candidate) {
            return false;
        }
        save(new QuorumState(epoch, NOBODY, candidate));
        electIn(electionDelay());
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
}
