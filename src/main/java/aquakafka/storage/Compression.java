package aquakafka.storage;

import java.io.IOException;
import java.io.InputStream;
import java.util.zip.GZIPInputStream;

/** 배치 압축 방식 - 선언 순서가 속성 비트의 번호 (CompressionType) */
public enum Compression {
    NONE, GZIP, SNAPPY, LZ4, ZSTD,
    /** 정해지지 않은 번호 */
    UNKNOWN;

    static Compression of(int id) {
        return id < UNKNOWN.ordinal() ? values()[id] : UNKNOWN;
    }

    /** 브로커가 안쪽 레코드를 볼 수 있는지 - 나머지는 JDK 에 해제 기능이 없어 받은 그대로 보관만 */
    boolean readable() {
        return this == NONE || this == GZIP;
    }

    InputStream open(InputStream in) throws IOException {
        return switch (this) {
            case NONE -> in;
            case GZIP -> new GZIPInputStream(in);
            case SNAPPY, LZ4, ZSTD, UNKNOWN -> throw new UnsupportedOperationException(toString());
        };
    }
}
