package aquakafka.group;

import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.Struct;
import aquakafka.storage.BatchRejected;
import aquakafka.storage.KeyValue;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

/**
 * __consumer_offsets 파티션 하나와 거기 저장되는 그룹들 (GroupCoordinatorShard)
 * 바뀐 내용은 로그에 저장한 뒤 메모리에 - 재시작하면 로그를 처음부터 읽어 복원
 * 쓰는 쪽은 모두 이 객체의 락 안에서
 */
final class GroupShard {

    private static final int LOAD_BYTES = 1024 * 1024;
    /** 브로커가 한 대 - 리더가 바뀌지 않음 */
    private static final int LEADER_EPOCH = 0;

    private final PartitionLog log;
    private final Map<String, Group> groups = new HashMap<>();
    final GroupConfig config;
    final Timers timers;
    final Membership membership = new Membership(this);
    final Offsets offsets = new Offsets(this);

    GroupShard(PartitionLog log, GroupConfig config, ScheduledExecutorService scheduler) {
        this.log = log;
        this.config = config;
        timers = new Timers(scheduler, this);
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

    /** @return 저장했으면 NONE, 아니면 클라이언트에게 알릴 코드 (CoordinatorOperationExceptionHelper) */
    ErrorCode write(List<KeyValue> records) {
        try {
            log.append(RecordBatch.of(System.currentTimeMillis(), records), LEADER_EPOCH);
            return ErrorCode.NONE;
        } catch (BatchRejected e) {
            System.err.printf("[aqua-kafka] %s 그룹 기록 거절: %s%n", log, e.getMessage());
            return ErrorCode.UNKNOWN_SERVER_ERROR;
        } catch (IOException e) {
            System.err.printf("[aqua-kafka] %s 그룹 기록 실패: %s%n", log, e);
            return ErrorCode.NOT_COORDINATOR;
        }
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
