package aquakafka.broker;

import static aquakafka.protocol.FieldNames.*;

import aquakafka.cluster.TopicNames;
import aquakafka.protocol.ErrorCode;
import aquakafka.protocol.RequestHeader;
import aquakafka.protocol.Struct;
import aquakafka.storage.BatchRejected;
import aquakafka.storage.BatchValidator;
import aquakafka.storage.PartitionLog;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** 메시지 쓰기 - 파티션마다 따로 성공하거나 실패 (KafkaApis.handleProduceRequest) */
final class ProduceHandler {

    private static final Set<Integer> VALID_ACKS = Set.of(-1, 0, 1);
    /** 내부 토픽에도 쓸 수 있는 클라이언트 이름 */
    private static final String ADMIN_CLIENT = "__admin_client";
    /** 토픽을 이름 대신 번호로 가리키는 첫 버전 */
    private static final int TOPIC_ID_VERSION = 13;
    /** 새 리더를 알려 주는 첫 버전 */
    private static final int NEW_LEADER_VERSION = 10;
    /** 거절이어도 로그의 시작 오프셋을 알려 주지 않는 사유 (ReplicaManager.appendToLocalLog) */
    private static final Set<ErrorCode> WITHOUT_START_OFFSET = Set.of(ErrorCode.CORRUPT_MESSAGE,
            ErrorCode.MESSAGE_TOO_LARGE, ErrorCode.RECORD_LIST_TOO_LARGE, ErrorCode.NOT_LEADER_OR_FOLLOWER);
    /** 모든 사본에 저장된 뒤에 응답 */
    private static final int ALL = -1;

    /** @param message 응답에 실을 문구 - 없으면 null */
    private record Refusal(ErrorCode error, String message) {

        Struct answer() {
            return failed(error).set(ERROR_MESSAGE, message);
        }
    }

    private final Topics topics;

    ProduceHandler(Topics topics) {
        this.topics = topics;
    }

    /** @return acks=all 이면 모든 사본에 저장될 때까지 나중에 끝날 수 있음 */
    CompletableFuture<Struct> handle(RequestHeader header, Struct body) {
        Optional<Refusal> refusal = refuse(body);
        int acks = body.int16(ACKS);
        ReplicationWait wait = new ReplicationWait();
        List<Struct> responses = new ArrayList<>();
        for (Struct request : body.structs(TOPIC_DATA)) {
            Optional<Topic> topic = topics.find(request.uuid(TOPIC_ID), request.string(NAME));
            List<Struct> results = new ArrayList<>();
            for (Struct partition : request.structs(PARTITION_DATA)) {
                Struct result = refusal.map(Refusal::answer)
                        .orElseGet(() -> append(header, topic, partition, acks, wait));
                results.add(result.set(INDEX, partition.int32(INDEX)));
            }
            responses.add(new Struct().set(NAME, request.string(NAME)).set(TOPIC_ID, request.uuid(TOPIC_ID))
                    .set(PARTITION_RESPONSES, results));
        }
        Struct response = new Struct().set(RESPONSES, responses);
        return (wait.isEmpty() ? CompletableFuture.completedFuture(null) : wait.start(body.int32(TIMEOUT_MS)))
                .thenApply(done -> header.version() < NEW_LEADER_VERSION ? response : withLeaders(response));
    }

    private Struct withLeaders(Struct response) {
        NewLeaders leaders = new NewLeaders(topics.cluster(), ErrorCode.NOT_LEADER_OR_FOLLOWER);
        for (Struct results : response.structs(RESPONSES)) {
            Optional<Topic> topic = topics.find(results.uuid(TOPIC_ID), results.string(NAME));
            for (Struct result : results.structs(PARTITION_RESPONSES)) {
                topic.flatMap(found -> found.partition(result.int32(INDEX)))
                        .ifPresent(partition -> leaders.tell(result, partition));
            }
        }
        return response.set(NODE_ENDPOINTS, leaders.nodes());
    }

    /** 한 파티션만 잘못돼도 요청 전체가 실패하는 사유 */
    private static Optional<Refusal> refuse(Struct body) {
        for (Struct topic : body.structs(TOPIC_DATA)) {
            for (Struct partition : topic.structs(PARTITION_DATA)) {
                ByteBuffer records = partition.bytes(RECORDS);
                if (records == null) {
                    return Optional.of(new Refusal(ErrorCode.UNKNOWN_SERVER_ERROR, null));
                }
                try {
                    if (RecordBatch.next(records.duplicate()).filter(RecordBatch::transactional).isPresent()) {
                        return Optional.of(new Refusal(ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED, null));
                    }
                } catch (BatchRejected e) {
                    return Optional.of(new Refusal(e.error(), e.getMessage()));
                }
            }
        }
        return Optional.empty();
    }

    private static Struct append(RequestHeader header, Optional<Topic> topic, Struct request, int acks,
                                 ReplicationWait wait) {
        if (topic.isEmpty() && header.version() >= TOPIC_ID_VERSION) {
            return failed(ErrorCode.UNKNOWN_TOPIC_ID);
        }
        return topic.flatMap(found -> found.partition(request.int32(INDEX)))
                .map(partition -> append(header, partition, request, acks, wait))
                .orElseGet(() -> failed(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
    }

    private static Struct append(RequestHeader header, Topic.Partition partition, Struct request, int acks,
                                 ReplicationWait wait) {
        RecordBatch batch;
        try {
            batch = BatchValidator.single(request.bytes(RECORDS), header.version());
        } catch (BatchRejected e) {
            return failed(e.error());
        }
        if (!VALID_ACKS.contains(acks)) {
            return failed(ErrorCode.INVALID_REQUIRED_ACKS);
        }
        if (TopicNames.internal(partition.topic()) && !header.clientId().equals(ADMIN_CLIENT)) {
            return failed(ErrorCode.INVALID_TOPIC_EXCEPTION);
        }
        ErrorCode refusal = partition.refusal(-1);
        if (refusal != ErrorCode.NONE) {
            return failed(refusal);
        }
        try {
            PartitionLog.Appended appended = partition.replica().append(batch, acks == ALL);
            Struct result = new Struct().error(ErrorCode.NONE).set(BASE_OFFSET, appended.baseOffset())
                    .set(LOG_APPEND_TIME_MS, appended.logAppendTime())
                    .set(LOG_START_OFFSET, partition.log().startOffset());
            if (acks == ALL) {
                wait.add(partition.replica(), appended.nextOffset(), result);
            }
            return result;
        } catch (BatchRejected e) {
            return rejected(e, partition.log().startOffset());
        } catch (IOException e) {
            partition.logFailure("쓰기", e);
            return failed(ErrorCode.KAFKA_STORAGE_ERROR);
        }
    }

    private static Struct failed(ErrorCode error) {
        return new Struct().error(error).set(BASE_OFFSET, -1L);
    }

    private static Struct rejected(BatchRejected e, long startOffset) {
        Struct result = failed(e.error());
        if (!WITHOUT_START_OFFSET.contains(e.error())) {
            result.set(LOG_START_OFFSET, startOffset);
        }
        if (!e.recordErrors().isEmpty()) {
            // 문구는 레코드마다 사유가 있을 때만
            result.set(ERROR_MESSAGE, e.getMessage()).set(RECORD_ERRORS, e.recordErrors().stream()
                    .map(record -> new Struct().set(BATCH_INDEX, record.index())
                            .set(BATCH_INDEX_ERROR_MESSAGE, record.message())).toList());
        }
        return result;
    }
}
