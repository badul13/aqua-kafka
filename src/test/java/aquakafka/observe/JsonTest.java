package aquakafka.observe;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

class JsonTest {

    @Test
    void 값마다_맞는_모양() {
        assertEquals("""
                {"text":"가","none":null,"number":-1,"yes":true,"known":3,"unknown":null}""",
                Json.object(json -> json.field("text", "가").field("none", (String) null).field("number", -1)
                        .field("yes", true).field("known", Optional.of(3)).field("unknown", Optional.empty())));
    }

    @Test
    void 따옴표와_제어_문자는_이스케이프() {
        assertEquals("""
                {"a\\"b":"\\\\ \\n\\r\\t \\u0001 {["}""",
                Json.object(json -> json.field("a\"b", "\\ \n\r\t \u0001 {[")));
    }

    @Test
    void 안쪽_객체와_배열_사이에만_쉼표() {
        assertEquals("""
                {"inner":{"a":1},"each":[{"n":1},{"n":2}],"numbers":[1, 2],"texts":["x","y"],"last":0}""",
                Json.object(json -> json.object("inner", inner -> inner.field("a", 1))
                        .objects("each", List.of(1, 2), (each, n) -> each.field("n", n))
                        .numbers("numbers", List.of(1, 2)).strings("texts", List.of("x", "y")).field("last", 0)));
    }

    @Test
    void 비어_있어도_괄호는_짝이_맞게() {
        assertEquals("[]", Json.array(List.<Integer>of(), (json, n) -> json.field("n", n)));
        assertEquals("""
                {"inner":{},"each":[],"numbers":[],"texts":[]}""",
                Json.object(json -> json.object("inner", inner -> { })
                        .objects("each", List.<Integer>of(), (each, n) -> each.field("n", n))
                        .numbers("numbers", List.of()).strings("texts", List.of())));
    }
}
