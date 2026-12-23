package aquakafka.protocol;

import java.nio.ByteBuffer;

/**
 * 요청 머리 - 종류·버전·짝 번호·보낸 쪽 이름
 *
 * @param correlationId 클라이언트가 정한 번호 - 응답에 그대로 돌려줌
 */
public record RequestHeader(Api api, int version, int correlationId, String clientId) {

    /** @throws InvalidRequestException 처리하지 않는 종류·버전, 또는 해석 불가 - 접속을 닫을 사유 */
    public static RequestHeader read(ByteBuffer in, Spans spans) {
        if (in.remaining() < 4) {
            throw new InvalidRequestException("Error parsing request header. Our best guess of the apiKeyId is: -1");
        }
        int key = in.getShort(in.position());
        int version = in.getShort(in.position() + 2);
        Api api = Api.of(key);
        if (api == null) {
            throw new InvalidRequestException("Received request for api with key " + key + " (" + ApiNames.of(key)
                    + ") and unsupported version " + version);
        }
        Struct header = Codec.read(Api.REQUEST_HEADER, api.requestHeaderVersion(version), in, spans);
        // ApiVersions 만 모르는 버전도 받음 - 지원 범위를 묻는 요청이라 클라이언트가 최신 버전부터 시도
        if (!api.supports(version) && api != Api.API_VERSIONS) {
            throw new InvalidRequestException("Received request for api with key " + key + " (" + ApiNames.of(key)
                    + ") and unsupported version " + version);
        }
        String clientId = header.string("ClientId");
        return new RequestHeader(api, version, header.int32("CorrelationId"), clientId == null ? "" : clientId);
    }

    /** 다른 브로커로 보낼 때 - 전체 길이 4바이트 + 머리 + 본문 */
    public byte[] request(Struct body) {
        ByteWriter out = new ByteWriter();
        out.int32(0);
        Codec.write(Api.REQUEST_HEADER, api.requestHeaderVersion(version), new Struct()
                .set("RequestApiKey", (short) api.key()).set("RequestApiVersion", (short) version)
                .set("CorrelationId", correlationId).set("ClientId", clientId), out);
        Codec.write(api.request(), version, body, out);
        out.int32At(0, out.size() - 4);
        return out.toByteArray();
    }

    /**
     * 내가 보낸 요청의 응답 본문
     *
     * @param in 길이 4바이트 다음부터
     * @throws InvalidRequestException 짝이 안 맞거나 해석 불가
     */
    public Struct readResponse(ByteBuffer in) {
        Struct header = Codec.read(Api.RESPONSE_HEADER, api.responseHeaderVersion(version), in, Spans.NONE);
        if (header.int32("CorrelationId") != correlationId) {
            throw new InvalidRequestException("Correlation id for response (" + header.int32("CorrelationId")
                    + ") does not match request (" + correlationId + ")");
        }
        return Codec.read(api.response(), version, in, Spans.NONE);
    }

    /** 본문을 읽지 않고 v0 으로 UNSUPPORTED_VERSION 응답할 요청 */
    public boolean unsupportedVersion() {
        return !api.supports(version);
    }

    /** 응답 본문에 쓸 버전 */
    public int responseVersion() {
        return unsupportedVersion() ? 0 : version;
    }

    /** 전체 길이 4바이트 + 응답 머리 + 본문 */
    public byte[] response(Struct body) {
        ByteWriter out = new ByteWriter();
        out.int32(0);
        Codec.write(Api.RESPONSE_HEADER, api.responseHeaderVersion(version),
                new Struct().set("CorrelationId", correlationId), out);
        Codec.write(api.response(), responseVersion(), body, out);
        out.int32At(0, out.size() - 4);
        return out.toByteArray();
    }
}
