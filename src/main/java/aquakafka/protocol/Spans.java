package aquakafka.protocol;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** 해석하면서 남기는 필드별 바이트 위치 - 바깥 필드가 안쪽 필드보다 먼저 */
public class Spans {

    /** 기록 안 함 - 요청 처리 경로용 */
    public static final Spans NONE = new Spans() {
        @Override
        int open(String name, String type, int start) {
            return -1;
        }

        @Override
        int openItem(int index, String type, int start) {
            return -1;
        }

        @Override
        void close(int index, int end, int prefix, Object value) {
        }

        @Override
        void records(ByteBuffer in, int end) {
        }

        @Override
        void bytes(FieldName<?> field, ByteBuffer in, int end) {
        }
    };

    /**
     * @param depth  들여쓰기 단계
     * @param start  시작 위치 - 전체 길이 4바이트부터 센 값
     * @param end    끝 다음 위치 - 해석이 중간에 끊겼으면 -1
     * @param prefix 앞쪽 길이 표기가 차지한 바이트 수
     * @param value  값 - 배열은 원소 수, 구조체·null 은 null
     */
    public record Span(int depth, String name, String type, int start, int end, int prefix, String value) {
    }

    private final List<Span> spans = new ArrayList<>();
    private int depth;

    Spans() {
    }

    int open(String name, String type, int start) {
        spans.add(new Span(depth++, name, type, start, -1, 0, null));
        return spans.size() - 1;
    }

    int openItem(int index, String type, int start) {
        return open("[" + index + "]", type, start);
    }

    void close(int index, int end, int prefix, Object value) {
        depth--;
        Span open = spans.get(index);
        spans.set(index, new Span(open.depth(), open.name(), open.type(), open.start(), end, prefix, show(value)));
    }

    /** index 부터 열린 채 남은 필드 모두 닫기 - 값 없이 */
    void abandon(int index, int end) {
        depth = spans.get(index).depth() + 1;
        for (int i = index + 1; i < spans.size(); i++) {
            Span span = spans.get(i);
            if (span.end() < 0) {
                spans.set(i, new Span(span.depth(), span.name(), span.type(), span.start(), end, 0, null));
            }
        }
    }

    /** 레코드 배치 안쪽까지 - 위치를 end 까지 옮기지는 않음 */
    void records(ByteBuffer in, int end) {
        RecordSpans.read(in, end, this);
    }

    /** 그룹 요청의 bytes 안쪽까지 - 읽히지 않으면 그대로, 위치는 어디로든 옮겨짐 */
    void bytes(FieldName<?> field, ByteBuffer in, int end) {
        ConsumerProtocol.read(field, in, end, this);
    }

    private static String show(Object value) {
        return switch (value) {
            case null -> null;
            case ByteBuffer bytes -> bytes.remaining() + " bytes";
            case Struct struct -> null;
            case List<?> list -> Integer.toString(list.size());
            case UUID uuid -> Uuids.text(uuid);
            default -> value.toString();
        };
    }

    public List<Span> list() {
        return spans;
    }
}
