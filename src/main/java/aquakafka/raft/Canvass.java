package aquakafka.raft;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.Api;
import aquakafka.protocol.Struct;

import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.IntFunction;

/** 나머지 투표자에게 표를 부탁하고 셈 */
final class Canvass {

    private final Peers peers;
    private final int timeout;

    Canvass(Peers peers, int timeout) {
        this.peers = peers;
        this.timeout = timeout;
    }

    /**
     * @param request 투표자마다 보낼 요청
     * @param learn   답에 적힌 임기와 리더를 받음 - 몰랐던 것이라 그만둬야 하면 true
     * @return 내 표까지 과반수가 찬성했으면 true
     */
    boolean wins(IntFunction<Struct> request, BiPredicate<Integer, Integer> learn) {
        // 답이 없으면 빈 값 - 남은 표를 기다릴지 판단하려면 실패도 세어야 함
        BlockingQueue<Optional<Struct>> answers = new LinkedBlockingQueue<>();
        for (int id : peers.ids()) {
            peers.ask(id, Api.VOTE, request.apply(id), timeout)
                    .handle((answer, e) -> answers.add(Optional.ofNullable(answer)
                            .flatMap(QuorumMessages::partition)));
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        int needed = (peers.ids().size() + 1) / 2;
        for (int left = peers.ids().size(); needed > 0 && left > 0; left--) {
            Optional<Struct> answer = next(answers, deadline);
            if (answer.isEmpty()) {
                continue;
            }
            Struct vote = answer.get();
            if (learn.test(vote.int32(LEADER_EPOCH), vote.int32(LEADER_ID))) {
                return false;
            }
            if (vote.bool(VOTE_GRANTED)) {
                needed--;
            }
        }
        return needed == 0;
    }

    private static Optional<Struct> next(BlockingQueue<Optional<Struct>> answers, long deadline) {
        try {
            Optional<Struct> answer = answers.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            return answer == null ? Optional.empty() : answer;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }
}
