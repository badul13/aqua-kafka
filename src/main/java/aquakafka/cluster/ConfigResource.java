package aquakafka.cluster;

import static aquakafka.protocol.FieldNames.RESOURCE_TYPE;

import aquakafka.protocol.Struct;

import java.util.Arrays;
import java.util.Optional;

/** 설정을 가진 대상의 종류 - 번호는 요청의 ResourceType (ConfigResource.Type) */
public enum ConfigResource {

    TOPIC(2), BROKER(4), BROKER_LOGGER(8), CLIENT_METRICS(16), GROUP(32);

    private final int code;

    ConfigResource(int code) {
        this.code = code;
    }

    /** @return 모르는 번호면 없음 */
    public static Optional<ConfigResource> of(Struct resource) {
        return Arrays.stream(values()).filter(type -> type.code == resource.int8(RESOURCE_TYPE)).findFirst();
    }
}
