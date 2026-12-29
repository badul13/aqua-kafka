package aquakafka.protocol;

import org.junit.jupiter.api.Test;

import java.util.HexFormat;
import java.util.Arrays;
import java.util.List;

import static aquakafka.protocol.FieldNames.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class DissectionTest {

    /** Metadata v1 · 짝 번호 7 · client id "ab" · 토픽 "abc" */
    private static final String METADATA = "00000015 0003 0001 00000007 0002 6162 00000001 0003 616263";

    private static byte[] hex(String text) {
        return HexFormat.of().parseHex(text.replace(" ", ""));
    }

    private static Spans.Span find(Dissection.Result result, String name) {
        return result.spans().stream().filter(span -> span.name().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void 요청_필드마다_바이트_위치() {
        Dissection.Result result = Dissection.request(hex(METADATA));
        assertNull(result.problem());
        assertEquals(16, result.headerEnd());
        assertEquals(new Spans.Span(0, "Size", "int32", 0, 4, 0, "21"), find(result, "Size"));
        assertEquals(new Spans.Span(0, "ClientId", "string", 12, 16, 2, "ab"), find(result, "ClientId"));
        assertEquals(new Spans.Span(0, "Topics", "[]struct", 16, 25, 4, "1"), find(result, "Topics"));
        assertEquals(new Spans.Span(2, "Name", "string", 20, 25, 2, "abc"), find(result, "Name"));
    }

    @Test
    void 처리하지_않는_종류는_머리까지만() {
        Dissection.Result result = Dissection.request(hex("0000000c 0015 0002 00000005 0002 6162"));
        assertEquals("Received request for api with key 21 (DeleteRecords) and unsupported version 2", result.problem());
        assertEquals(List.of("Size", "RequestApiKey", "RequestApiVersion", "CorrelationId", "ClientId"),
                result.spans().stream().map(Spans.Span::name).toList());
    }

    @Test
    void 중간에_끊긴_본문은_읽은_데까지와_이유() {
        byte[] whole = hex(METADATA);
        Dissection.Result result = Dissection.request(Arrays.copyOf(whole, whole.length - 2));
        assertNotNull(result.problem());
        assertEquals(-1, find(result, "Name").end());
    }

    @Test
    void 너무_짧은_바이트도_예외_없음() {
        byte[] whole = hex(METADATA);
        for (int length = 4; length <= whole.length; length++) {
            assertNotNull(Dissection.request(Arrays.copyOf(whole, length)));
        }
    }

    @Test
    void 응답은_요청의_종류와_버전으로_해석() {
        RequestHeader header = new RequestHeader(Api.API_VERSIONS, 3, 9, "");
        byte[] frame = header.response(new Struct().error(ErrorCode.NONE).set(API_KEYS, List.of()));
        Dissection.Result result = Dissection.response(18, 3, frame);
        assertNull(result.problem());
        // flexible 버전이어도 ApiVersions 응답 머리에는 태그 구역 없음
        assertEquals(8, result.headerEnd());
        assertEquals("9", find(result, "CorrelationId").value());
    }
}
