package aquakafka.protocol;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.UUID;

/** Kafka Uuid 표기 - 16바이트를 base64url 22글자로 */
public final class Uuids {

    public static final UUID ZERO = new UUID(0, 0);
    /** __cluster_metadata 의 번호 (Uuid.METADATA_TOPIC_ID) */
    public static final UUID METADATA = new UUID(0, 1);

    private Uuids() {
    }

    /** 예약 값과 "-" 로 시작하는 표기 제외 - 명령줄 옵션으로 오인 방지 (Uuid.randomUuid) */
    public static UUID random() {
        UUID uuid = UUID.randomUUID();
        while (uuid.equals(ZERO) || uuid.equals(METADATA) || text(uuid).startsWith("-")) {
            uuid = UUID.randomUUID();
        }
        return uuid;
    }

    public static String text(UUID uuid) {
        byte[] bytes = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits()).array();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public static UUID parse(String text) {
        ByteBuffer bytes = ByteBuffer.wrap(Base64.getUrlDecoder().decode(text));
        return new UUID(bytes.getLong(), bytes.getLong());
    }
}
