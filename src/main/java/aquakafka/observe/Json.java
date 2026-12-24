package aquakafka.observe;

import java.util.Collection;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** 고정된 몇 가지 모양만 출력 - 라이브러리 없이 직접 작성 */
final class Json {

    private final StringBuilder out = new StringBuilder();

    private Json() {
    }

    static String object(Consumer<Json> fields) {
        Json json = new Json();
        json.braces(fields);
        return json.out.toString();
    }

    /** 객체의 배열 */
    static <T> String array(Iterable<T> items, BiConsumer<Json, T> fields) {
        Json json = new Json();
        json.brackets(items, fields);
        return json.out.toString();
    }

    /** null은 JSON null */
    Json field(String name, String value) {
        name(name);
        string(value);
        return this;
    }

    Json field(String name, long value) {
        name(name);
        out.append(value);
        return this;
    }

    Json field(String name, boolean value) {
        name(name);
        out.append(value);
        return this;
    }

    /** 비어 있으면 JSON null */
    Json field(String name, Optional<Integer> value) {
        name(name);
        out.append(value.map(String::valueOf).orElse("null"));
        return this;
    }

    Json object(String name, Consumer<Json> fields) {
        name(name);
        braces(fields);
        return this;
    }

    <T> Json objects(String name, Iterable<T> items, BiConsumer<Json, T> fields) {
        name(name);
        brackets(items, fields);
        return this;
    }

    Json numbers(String name, Collection<Integer> values) {
        name(name);
        // 숫자만이면 자바의 [1, 2] 가 그대로 JSON
        out.append(values);
        return this;
    }

    Json strings(String name, Collection<String> values) {
        name(name);
        out.append('[');
        for (String value : values) {
            separate();
            string(value);
        }
        out.append(']');
        return this;
    }

    private void braces(Consumer<Json> fields) {
        out.append('{');
        fields.accept(this);
        out.append('}');
    }

    private <T> void brackets(Iterable<T> items, BiConsumer<Json, T> fields) {
        out.append('[');
        for (T item : items) {
            separate();
            braces(json -> fields.accept(json, item));
        }
        out.append(']');
    }

    private void name(String name) {
        separate();
        string(name);
        out.append(':');
    }

    /** 첫 항목이 아니면 쉼표 */
    private void separate() {
        char last = out.charAt(out.length() - 1);
        if (last != '{' && last != '[') {
            out.append(',');
        }
    }

    private void string(String text) {
        if (text == null) {
            out.append("null");
            return;
        }
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
