package aquakafka.raft;

import static aquakafka.protocol.Field.array;
import static aquakafka.protocol.Field.field;
import static aquakafka.protocol.Type.INT16;
import static aquakafka.protocol.Type.INT32;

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
            field("Version", INT16, "0+"),
            field("LeaderId", INT32, "0+"),
            array("Voters", "0+",
                    field("VoterId", INT32, "0+")),
            array("GrantingVoters", "0+",
                    field("VoterId", INT32, "0+")));

    private LeaderChange() {
    }

    static KeyValue record(int leader, List<Voter> voters) {
        ByteWriter out = new ByteWriter();
        Codec.write(MESSAGE, 0, new Struct().set("LeaderId", leader).set("Voters",
                voters.stream().map(voter -> new Struct().set("VoterId", voter.id())).toList()), out);
        return new KeyValue(ByteBuffer.allocate(4).putShort((short) 0).putShort(TYPE).flip(),
                ByteBuffer.wrap(out.toByteArray()));
    }
}
