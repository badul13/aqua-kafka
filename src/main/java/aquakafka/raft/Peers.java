package aquakafka.raft;

import aquakafka.network.Peer;
import aquakafka.protocol.Api;
import aquakafka.protocol.Struct;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/** 나머지 투표자로 가는 접속 - 기록을 읽는 요청은 오래 붙잡혀 있어 따로 */
final class Peers implements AutoCloseable {

    private final Map<Integer, Peer> fetches = new HashMap<>();
    private final Map<Integer, Peer> requests = new HashMap<>();
    private final Executor calls;

    /** @param calls 응답을 기다릴 스레드 */
    Peers(int nodeId, List<Voter> voters, Executor calls) {
        this.calls = calls;
        String name = "raft-client-" + nodeId;
        for (Voter voter : voters) {
            if (voter.id() != nodeId) {
                fetches.put(voter.id(), new Peer(voter.host(), voter.port(), name));
                requests.put(voter.id(), new Peer(voter.host(), voter.port(), name));
            }
        }
    }

    Set<Integer> ids() {
        return requests.keySet();
    }

    /** 리더의 기록 읽기 - 응답이 올 때까지 기다림 */
    Struct fetch(int leader, Struct request, int timeout) throws IOException {
        return fetches.get(leader).send(Api.FETCH, request, timeout);
    }

    /** @return 접속하지 못했거나 timeout 안에 답이 없으면 실패 */
    CompletableFuture<Struct> ask(int id, Api api, Struct request, int timeout) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return requests.get(id).send(api, request, timeout);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, calls);
    }

    @Override
    public void close() {
        fetches.values().forEach(Peer::close);
        requests.values().forEach(Peer::close);
    }
}
