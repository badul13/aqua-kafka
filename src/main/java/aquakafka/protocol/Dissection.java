package aquakafka.protocol;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** 오간 바이트를 필드 단위로 나눔 - 화면용, 처리 경로에서는 쓰지 않음 */
public final class Dissection {

    /**
     * @param headerEnd 머리와 본문의 경계 - 여기부터 본문
     * @param problem   중간에 막힌 이유 - 끝까지 나눴으면 null
     */
    public record Result(List<Spans.Span> spans, int headerEnd, String problem) {
    }

    private Dissection() {
    }

    /** @param frame 전체 길이 4바이트 포함 */
    public static Result request(byte[] frame) {
        ByteBuffer in = ByteBuffer.wrap(frame);
        Spans spans = new Spans();
        int headerEnd = frame.length;
        try {
            size(in, spans);
            RequestHeader header = RequestHeader.read(in, spans);
            headerEnd = in.position();
            if (!header.unsupportedVersion()) {
                Codec.read(header.api().request(), header.version(), in, spans);
            }
            return new Result(spans.list(), headerEnd, null);
        } catch (InvalidRequestException e) {
            if (spans.list().size() <= 1 && frame.length >= 12) {
                return rejected(frame, e.getMessage());
            }
            return new Result(spans.list(), headerEnd, e.getMessage());
        }
    }

    /** 처리하지 않는 종류 - 어느 버전이든 자리가 같은 머리 앞부분까지만 */
    private static Result rejected(byte[] frame, String problem) {
        ByteBuffer in = ByteBuffer.wrap(frame);
        Spans spans = new Spans();
        size(in, spans);
        List<Spans.Span> list = new ArrayList<>(spans.list());
        try {
            Spans header = new Spans();
            Codec.read(Api.REQUEST_HEADER, 1, in, header);
            list.addAll(header.list());
        } catch (InvalidRequestException ignored) {
            // 머리도 못 읽는 요청 - 길이만 표시
        }
        return new Result(list, in.position(), problem);
    }

    /** @param apiKey 요청의 종류·버전 - 응답에는 적혀 있지 않음 */
    public static Result response(int apiKey, int version, byte[] frame) {
        ByteBuffer in = ByteBuffer.wrap(frame);
        Spans spans = new Spans();
        Api api = Api.of(apiKey).orElseThrow();
        int headerEnd = frame.length;
        try {
            size(in, spans);
            Codec.read(Api.RESPONSE_HEADER, api.responseHeaderVersion(version), in, spans);
            headerEnd = in.position();
            Codec.read(api.response(), api.supports(version) ? version : 0, in, spans);
            return new Result(spans.list(), headerEnd, null);
        } catch (InvalidRequestException e) {
            return new Result(spans.list(), headerEnd, e.getMessage());
        }
    }

    private static void size(ByteBuffer in, Spans spans) {
        int span = spans.open("Size", "int32", 0);
        spans.close(span, 4, 0, in.getInt());
    }
}
