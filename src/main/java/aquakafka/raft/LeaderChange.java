package aquakafka.raft;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.FieldNames.*;

import aquakafka.protocol.ByteWriter;
import aquakafka.protocol.Codec;
import aquakafka.protocol.Schema;
import aquakafka.protocol.Struct;
import aquakafka.storage.KeyValue;

import java.nio.ByteBuffer;
import java.util.List;

/** 새 리더가 임기의 처음에 남기는 기록 (LeaderChangeMessage) */
final class LeaderChange {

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
}
