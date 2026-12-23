package aquakafka.group;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.replica.Replica;
import aquakafka.storage.BatchRejected;
import aquakafka.storage.KeyValue;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * __consumer_offsets 파티션 하나와 거기 저장되는 그룹들 (GroupCoordinatorShard)
 * 바뀐 내용은 로그에 저장한 뒤 메모리에 - 재시작하면 로그를 처음부터 읽어 복원
 * 쓰는 쪽은 모두 이 객체의 락 안에서
 */
final class GroupShard {

    private static final int LOAD_BYTES = 1024 * 1024;
    /** offsets.commit.timeout.ms */
    private static final int COMMIT_TIMEOUT = 5000;
    private static final Timers.Key COMMIT = new Timers.Key(Timers.Kind.COMMIT, "", "");

    /** @param offset 이 앞까지 모든 사본에 저장되면 끝 */
    private record Waiting(long offset, long since, Consumer<ErrorCode> then) {
    }

    private final Replica replica;
    private final PartitionLog log;
    private final ScheduledExecutorService scheduler;
    /** 저장한 순서대로 - 넣고 빼기는 락 안에서, 비었는지는 아무 데서나 */
    private final Deque<Waiting> waiting = new ConcurrentLinkedDeque<>();
    /** 마지막으로 저장한 기록의 다음 자리 */
    private long written;
    private final Map<String, Group> groups = new HashMap<>();
    final GroupConfig config;
    final Timers timers;
    final Membership membership = new Membership(this);
    final Offsets offsets = new Offsets(this);

    GroupShard(Replica replica, GroupConfig config, ScheduledExecutorService scheduler) {
        this.replica = replica;
        this.log = replica.log();
        this.config = config;
        this.scheduler = scheduler;
        timers = new Timers(scheduler, this);
        replica.watch(() -> {
            // 메시지를 받은 스레드 - 그룹의 락을 기다리지 않게 넘김
            if (!waiting.isEmpty()) {
                scheduler.execute(this::finishCommitted);
            }
        });
    }

    /** 없으면 null */
    Group find(String id) {
        return groups.get(id);
    }

    Collection<Group> groups() {
        return groups.values();
    }

    Group findOrCreate(String id) {
        return groups.computeIfAbsent(id, name -> new Group(name, System.currentTimeMillis()));
    }

    void remove(Group group) {
        groups.remove(group.id);
    }

    /**
     * 이 브로커에 저장 - 나머지 사본까지는 whenCommitted 로
     *
     * @return 저장했으면 NONE, 아니면 클라이언트에게 알릴 코드 (CoordinatorOperationExceptionHelper)
     */
    ErrorCode write(List<KeyValue> records) {
        try {
            written = replica.append(RecordBatch.of(System.currentTimeMillis(), records), false).nextOffset();
            return ErrorCode.NONE;
        } catch (BatchRejected e) {
            if (e.error() == ErrorCode.NOT_LEADER_OR_FOLLOWER) {
                return ErrorCode.NOT_COORDINATOR;
            }
            System.err.printf("[aqua-kafka] %s 그룹 기록 거절: %s%n", log, e.getMessage());
            return ErrorCode.UNKNOWN_SERVER_ERROR;
        } catch (IOException e) {
            System.err.printf("[aqua-kafka] %s 그룹 기록 실패: %s%n", log, e);
            return ErrorCode.NOT_COORDINATOR;
        }
    }

    /**
     * 지금까지 쓴 것이 모든 사본에 저장된 뒤에 - 이미 저장됐으면 바로
     *
     * @param then 받는 값은 NONE, 제때 안 되면 클라이언트에게 알릴 코드
     */
    void whenCommitted(Consumer<ErrorCode> then) {
        Waiting last = new Waiting(written, System.nanoTime(), then);
        waiting.addLast(last);
        if (waiting.peekFirst() != last) {
            return;
        }
        if (committed(last)) {
            waiting.removeFirst();
            then.accept(ErrorCode.NONE);
        } else {
            awaitCommit(last);
        }
    }

    /** 응답을 저장 뒤로 미룸 - 받은 쪽은 이 브로커가 죽어도 남는 내용만 보게 */
    <T> CompletableFuture<T> afterCommit(T result, Function<ErrorCode, T> failed) {
        CompletableFuture<T> response = new CompletableFuture<>();
        whenCommitted(error -> response.complete(error == ErrorCode.NONE ? result : failed.apply(error)));
        return response;
    }

    private boolean committed(Waiting one) {
        return log.highWatermark() >= one.offset;
    }

    private synchronized void finishCommitted() {
        while (!waiting.isEmpty() && committed(waiting.getFirst())) {
            waiting.removeFirst().then.accept(ErrorCode.NONE);
        }
    }

    /** 가장 오래된 것부터 하나씩 시간을 잼 */
    private void awaitCommit(Waiting oldest) {
        long left = COMMIT_TIMEOUT - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - oldest.since);
        timers.start(COMMIT, Math.max(0, left), () -> {
            finishCommitted();
            if (waiting.peekFirst() == oldest) {
                waiting.removeFirst();
                oldest.then.accept(ErrorCode.COORDINATOR_NOT_AVAILABLE);
            }
            if (!waiting.isEmpty()) {
                awaitCommit(waiting.getFirst());
            }
        });
    }

    /** 저장된 기록을 순서대로 반영 - 나중 기록이 앞의 것을 대신함 */
    void load() throws IOException {
        long offset = log.startOffset();
        while (offset < log.endOffset()) {
            ByteBuffer in = log.read(offset, LOAD_BYTES, true).records();
            for (RecordBatch batch = RecordBatch.next(in); batch != null; batch = RecordBatch.next(in)) {
                if (!batch.control()) {
                    batch.records().forEach(this::replay);
                }
                offset = batch.lastOffset() + 1;
            }
        }
        List.copyOf(groups.values()).forEach(membership::resume);
        offsets.scheduleExpiry();
    }

    private void replay(KeyValue saved) {
        switch (GroupRecords.kind(saved.key())) {
            case GroupRecords.GROUP -> {
                String id = GroupRecords.readGroupKey(saved.key()).string("Group");
                if (saved.value() == null) {
                    groups.remove(id);
                } else {
                    GroupRecords.restore(findOrCreate(id), saved.value());
                }
            }
            case GroupRecords.OLD_OFFSET, GroupRecords.OFFSET -> {
                Struct key = GroupRecords.readOffsetKey(saved.key());
                String id = key.string("Group");
                if (saved.value() != null) {
                    findOrCreate(id).commit(key.string("Topic"), key.int32("Partition"),
                            GroupRecords.readOffset(saved.value()));
                } else if (groups.containsKey(id)) {
                    find(id).forget(key.string("Topic"), key.int32("Partition"));
                }
            }
            default -> {
                // 새 방식의 그룹 기록 - 종류가 다르면 무시 (CoordinatorLoaderImpl)
            }
        }
    }
}
