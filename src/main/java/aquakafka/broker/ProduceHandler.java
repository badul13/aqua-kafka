package aquakafka.broker;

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
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/** 메시지 쓰기 - 파티션마다 따로 성공하거나 실패 (KafkaApis.handleProduceRequest) */
final class ProduceHandler {

    private static final Set<Integer> VALID_ACKS = Set.of(-1, 0, 1);
    /** 내부 토픽에도 쓸 수 있는 클라이언트 이름 */
    private static final String ADMIN_CLIENT = "__admin_client";
    /** 토픽을 이름 대신 번호로 가리키는 첫 버전 */
    private static final int TOPIC_ID_VERSION = 13;
    /** 거절이어도 로그의 시작 오프셋을 알려 주지 않는 사유 (ReplicaManager.appendToLocalLog) */
    private static final Set<ErrorCode> WITHOUT_START_OFFSET = Set.of(ErrorCode.CORRUPT_MESSAGE,
            ErrorCode.MESSAGE_TOO_LARGE, ErrorCode.RECORD_LIST_TOO_LARGE, ErrorCode.NOT_LEADER_OR_FOLLOWER);
    /** 모든 사본에 저장된 뒤에 응답 */
    private static final int ALL = -1;

    /** @param message 응답에 실을 문구 - 없으면 null */
    private record Refusal(ErrorCode error, String message) {
    }

    private final Topics topics;

    ProduceHandler(Topics topics) {
        this.topics = topics;
    }

    /** @return acks=all 이면 모든 사본에 저장될 때까지 나중에 끝날 수 있음 */
    CompletableFuture<Struct> handle(RequestHeader header, Struct body) {
        Refusal refusal = refuse(body);
        int acks = body.int16("Acks");
        ReplicationWait wait = new ReplicationWait();
        List<Struct> responses = new ArrayList<>();
        for (Struct request : body.structs("TopicData")) {
            Topic topic = topics.find(request.uuid("TopicId"), request.string("Name"));
            List<Struct> results = new ArrayList<>();
            for (Struct partition : request.structs("PartitionData")) {
                Struct result = refusal != null ? failed(refusal.error).set("ErrorMessage", refusal.message)
                        : append(header, topic, partition, acks, wait);
                results.add(result.set("Index", partition.int32("Index")));
            }
            responses.add(new Struct().set("Name", request.string("Name")).set("TopicId", request.uuid("TopicId"))
                    .set("PartitionResponses", results));
        }
        Struct response = new Struct().set("Responses", responses);
        return wait.isEmpty() ? CompletableFuture.completedFuture(response)
                : wait.start(body.int32("TimeoutMs")).thenApply(done -> response);
    }

    /** 한 파티션만 잘못돼도 요청 전체가 실패하는 사유 - 없으면 null */
    private static Refusal refuse(Struct body) {
        for (Struct topic : body.structs("TopicData")) {
            for (Struct partition : topic.structs("PartitionData")) {
                ByteBuffer records = partition.records("Records");
                if (records == null) {
                    return new Refusal(ErrorCode.UNKNOWN_SERVER_ERROR, null);
                }
                try {
                    RecordBatch batch = RecordBatch.next(records.duplicate());
                    if (batch != null && batch.transactional()) {
                        return new Refusal(ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED, null);
                    }
                } catch (BatchRejected e) {
                    return new Refusal(e.error(), e.getMessage());
                }
            }
        }
        return null;
    }

    private Struct append(RequestHeader header, Topic topic, Struct request, int acks, ReplicationWait wait) {
        if (topic == null && header.version() >= TOPIC_ID_VERSION) {
            return failed(ErrorCode.UNKNOWN_TOPIC_ID);
        }
        Topic.Partition partition = topic == null ? null : topic.partition(request.int32("Index"));
        if (partition == null) {
            return failed(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
        }
        RecordBatch batch;
        try {
            batch = BatchValidator.single(request.records("Records"), header.version());
        } catch (BatchRejected e) {
            return failed(e.error());
        }
        if (!VALID_ACKS.contains(acks)) {
            return failed(ErrorCode.INVALID_REQUIRED_ACKS);
        }
        if (TopicNames.internal(topic.name()) && !header.clientId().equals(ADMIN_CLIENT)) {
            return failed(ErrorCode.INVALID_TOPIC_EXCEPTION);
        }
        ErrorCode refusal = partition.refusal(-1);
        if (refusal != null) {
            return failed(refusal);
        }
        try {
            PartitionLog.Appended appended = partition.replica().append(batch, acks == ALL);
            Struct result = new Struct().error(ErrorCode.NONE).set("BaseOffset", appended.baseOffset())
                    .set("LogAppendTimeMs", appended.logAppendTime())
                    .set("LogStartOffset", partition.log().startOffset());
            if (acks == ALL) {
                wait.add(partition.replica(), appended.nextOffset(), result);
            }
            return result;
        } catch (BatchRejected e) {
            return rejected(e, partition.log().startOffset());
        } catch (IOException e) {
            topic.logFailure(partition, "쓰기", e);
            return failed(ErrorCode.KAFKA_STORAGE_ERROR);
        }
    }

    private static Struct failed(ErrorCode error) {
        return new Struct().error(error).set("BaseOffset", -1L);
    }

    private static Struct rejected(BatchRejected e, long startOffset) {
        Struct result = failed(e.error());
        if (!WITHOUT_START_OFFSET.contains(e.error())) {
            result.set("LogStartOffset", startOffset);
        }
        if (!e.recordErrors().isEmpty()) {
            // 문구는 레코드마다 사유가 있을 때만
            result.set("ErrorMessage", e.getMessage()).set("RecordErrors", e.recordErrors().stream()
                    .map(record -> new Struct().set("BatchIndex", record.index())
                            .set("BatchIndexErrorMessage", record.message())).toList());
        }
        return result;
    }
}
