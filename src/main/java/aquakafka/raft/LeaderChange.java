package aquakafka.raft;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ByteWriter;
import aquakafka.protocol.Codec;
import aquakafka.protocol.Schema;
import aquakafka.protocol.Spans;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;
import aquakafka.storage.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;

/** 새 리더가 임기의 처음에 남기는 기록 (LeaderChangeMessage) */
public final class LeaderChange {

    /** 기록의 종류 (ControlRecordType.LEADER_CHANGE) */
    private static final short TYPE = 2;

    private static final Schema MESSAGE = Schema.of("LeaderChangeMessage", "0+",
            field(VERSION, "0+"),
            field(LEADER_ID, "0+"),
            array(VOTERS, "0+",
                    field(VOTER_ID, "0+")),
            array(GRANTING_VOTERS, "0+",
                    field(VOTER_ID, "0+")));

    private LeaderChange() {
    }

    static KeyValue record(int leader, List<Voter> voters) {
        ByteWriter out = new ByteWriter();
        Codec.write(MESSAGE, 0, new Struct().set(LEADER_ID, leader).set(VOTERS,
                voters.stream().map(voter -> new Struct().set(VOTER_ID, voter.id())).toList()), out);
        return new KeyValue(ByteBuffer.allocate(4).putShort((short) 0).putShort(TYPE).flip(),
                ByteBuffer.wrap(out.toByteArray()));
    }

    /** 이 기록을 남긴 리더 - 다른 기록이면 없음 */
    public static Optional<Integer> leader(RecordBatch batch) throws IOException {
        if (!batch.control()) {
            return Optional.empty();
        }
        KeyValue record = batch.records().getFirst();
        if (record.key().getShort(record.key().position() + Short.BYTES) != TYPE) {
            return Optional.empty();
        }
        return Optional.of(Codec.read(MESSAGE, 0, record.value().duplicate(), Spans.NONE).int32(LEADER_ID));
    }
}
