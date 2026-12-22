package aquakafka.group;

import aquakafka.protocol.Struct;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** 그룹의 멤버 하나 (ClassicGroupMember) */
final class Member {

    static final ByteBuffer NOTHING = ByteBuffer.allocate(0);

    /**
     * 파티션을 나누는 방식 하나
     *
     * @param metadata 그 방식으로 나눌 때 필요한 정보 - 브로커는 뜻을 모르고 리더에게 전달만
     */
    record Protocol(String name, ByteBuffer metadata) {
    }

    final String id;
    /** 껐다 켜도 같은 멤버로 알아보는 이름 - 안 정했으면 null (group.instance.id) */
    final String instanceId;
    final String clientId;
    final String clientHost;
    private List<Protocol> protocols;
    private int rebalanceTimeout;
    private int sessionTimeout;
    /** 맡은 파티션 - 리더가 만든 바이트 그대로 */
    ByteBuffer assignment = NOTHING;
    /** 참가한 뒤 첫 세대를 아직 못 받음 */
    boolean fresh;
    /** 그때까지 소식이 없으면 빠지는 시각 - 화면용 */
    long expiresAt;
    /** 보류한 JoinGroup·SyncGroup 응답 - 없으면 null */
    private CompletableFuture<Struct> join;
    private CompletableFuture<Struct> sync;

    Member(String id, String instanceId, String clientId, String clientHost, List<Protocol> protocols,
           int rebalanceTimeout, int sessionTimeout) {
        this.id = id;
        this.instanceId = instanceId;
        this.clientId = clientId;
        this.clientHost = clientHost;
        update(protocols, rebalanceTimeout, sessionTimeout);
    }

    /** 번호만 바꾼 사본 - 보류한 응답은 옮기지 않음 */
    Member renamed(String newId) {
        Member copy = new Member(newId, instanceId, clientId, clientHost, protocols, rebalanceTimeout, sessionTimeout);
        copy.assignment = assignment;
        return copy;
    }

    void update(List<Protocol> protocols, int rebalanceTimeout, int sessionTimeout) {
        this.protocols = protocols;
        this.rebalanceTimeout = rebalanceTimeout;
        this.sessionTimeout = sessionTimeout;
    }

    List<Protocol> protocols() {
        return protocols;
    }

    int rebalanceTimeout() {
        return rebalanceTimeout;
    }

    int sessionTimeout() {
        return sessionTimeout;
    }

    boolean supports(String protocol) {
        return protocols.stream().anyMatch(one -> one.name.equals(protocol));
    }

    ByteBuffer metadata(String protocol) {
        return protocols.stream().filter(one -> one.name.equals(protocol)).findFirst().orElseThrow().metadata;
    }

    boolean joining() {
        return join != null;
    }

    void awaitJoin(CompletableFuture<Struct> response) {
        join = response;
    }

    void awaitSync(CompletableFuture<Struct> response) {
        sync = response;
    }

    /** @return 보류한 응답이 없었으면 false */
    boolean answerJoin(Struct response) {
        CompletableFuture<Struct> waiting = join;
        join = null;
        return waiting != null && waiting.complete(response);
    }

    boolean answerSync(Struct response) {
        CompletableFuture<Struct> waiting = sync;
        sync = null;
        return waiting != null && waiting.complete(response);
    }

    boolean waiting() {
        return join != null || sync != null;
    }

    /** 응답을 기다리는 동안에는 하트비트를 못 보냄 - 세션이 끝난 것으로 치지 않음 */
    boolean excused() {
        return !fresh && waiting();
    }
}
