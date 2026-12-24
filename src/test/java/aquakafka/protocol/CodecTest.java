package aquakafka.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CodecTest {

    private static ByteBuffer hex(String text) {
        return ByteBuffer.wrap(HexFormat.of().parseHex(text.replace(" ", "")));
    }

    private static String write(Schema schema, int version, Struct value) {
        ByteWriter out = new ByteWriter();
        Codec.write(schema, version, value, out);
        return HexFormat.of().formatHex(out.toByteArray());
    }

    @Test
    void 옛_버전은_int32_배열_길이와_int16_문자열_길이() {
        Struct request = Codec.read(Api.METADATA.request(), 1, hex("00000001 0003 616263"), Spans.NONE);
        assertEquals("abc", request.structs(TOPICS).getFirst().string(NAME));
        // v4 부터 있는 필드 - 정의의 기본값
        assertTrue(request.bool(ALLOW_AUTO_TOPIC_CREATION));
    }

    @Test
    void flexible_버전은_길이_더하기_1_과_태그_구역() {
        // Topics 1개(02) · 이름 3글자(04) · 태그 0개 · bool 3개 · 태그 0개
        Struct request = Codec.read(Api.METADATA.request(), 9, hex("02 04 616263 00 00 00 00 00"), Spans.NONE);
        assertEquals("abc", request.structs(TOPICS).getFirst().string(NAME));
        assertEquals(false, request.bool(ALLOW_AUTO_TOPIC_CREATION));
    }

    @Test
    void null_배열과_빈_배열_구분() {
        assertNull(Codec.read(Api.METADATA.request(), 1, hex("ffffffff"), Spans.NONE).structs(TOPICS));
        assertEquals(List.of(), Codec.read(Api.METADATA.request(), 1, hex("00000000"), Spans.NONE).structs(TOPICS));
        assertNull(Codec.read(Api.METADATA.request(), 9, hex("00 01 00 00 00"), Spans.NONE).structs(TOPICS));
    }

    @Test
    void 모르는_태그는_건너뜀() {
        Struct request = Codec.read(Api.API_VERSIONS.request(), 3, hex("02 61 02 31 01 63 02 ffff"), Spans.NONE);
        assertEquals("a", request.string(CLIENT_SOFTWARE_NAME));
        assertEquals("1", request.string(CLIENT_SOFTWARE_VERSION));
    }

    @Test
    void 잘못된_바이트는_거절() {
        Schema metadata = Api.METADATA.request();
        for (String bad : List.of(
                "00000005",          // 원소 부족
                "7fffffff",          // 남은 바이트보다 큰 길이
                "00000001 ffff",     // null 금지 자리
                "00000001 0005 61",  // 문자열 부족
                "0000")) {           // 길이 부족
            assertThrows(InvalidRequestException.class, () -> Codec.read(metadata, 1, hex(bad), Spans.NONE), bad);
        }
        assertThrows(InvalidRequestException.class,
                () -> Codec.read(metadata, 9, hex("ffffffffffff"), Spans.NONE), "끝나지 않는 varint");
    }

    @Test
    void 기본값인_태그_필드는_쓰지_않음() {
        Struct empty = new Struct().error(ErrorCode.NONE).set(API_KEYS, List.of());
        assertEquals("0000" + "01" + "00000000" + "00", write(Api.API_VERSIONS.response(), 3, empty));
        // 태그 1번 · 길이 8 · int64 5
        assertEquals("0000" + "01" + "00000000" + "01" + "01" + "08" + "0000000000000005",
                write(Api.API_VERSIONS.response(), 3, empty.set(FINALIZED_FEATURES_EPOCH, 5L)));
    }

    @Test
    void 정의에_없는_필드_이름은_예외() {
        assertThrows(IllegalArgumentException.class,
                () -> write(Api.METADATA.response(), 1, new Struct().set(PARTITIONS, List.of())));
    }

    @Test
    void 두_바이트_넘는_varint_왕복() {
        for (int value : new int[] {0, 1, 127, 128, 300, 16_384, Integer.MAX_VALUE, -1}) {
            ByteWriter out = new ByteWriter();
            out.unsignedVarint(value);
            assertEquals(value, Varints.readUnsigned(ByteBuffer.wrap(out.toByteArray())));
        }
    }

    @Test
    void 모든_버전의_응답을_쓰고_다시_읽기() {
        Struct partition = new Struct().error(ErrorCode.NONE).set(PARTITION_INDEX, 0).set(LEADER_ID, 1)
                .set(REPLICA_NODES, List.of(1)).set(ISR_NODES, List.of(1));
        Struct response = new Struct()
                .set(BROKERS, List.of(new Struct().set(NODE_ID, 1).set(HOST, "h").set(PORT, 9092)))
                .set(TOPICS, List.of(new Struct().error(ErrorCode.NONE).set(NAME, "t")
                        .set(PARTITIONS, List.of(partition))));
        for (int version = 0; version <= Api.METADATA.maxVersion(); version++) {
            ByteWriter out = new ByteWriter();
            Codec.write(Api.METADATA.response(), version, response, out);
            ByteBuffer in = ByteBuffer.wrap(out.toByteArray());
            Struct back = Codec.read(Api.METADATA.response(), version, in, Spans.NONE);
            assertEquals(0, in.remaining(), "v" + version);
            assertEquals("t", back.structs(TOPICS).getFirst().string(NAME));
            assertEquals(List.of(1), back.structs(TOPICS).getFirst().structs(PARTITIONS).getFirst()
                    .int32s(REPLICA_NODES));
        }
    }
}
