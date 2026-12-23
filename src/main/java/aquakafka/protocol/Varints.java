package aquakafka.protocol;

import java.nio.ByteBuffer;

/** 가변 길이 정수 - 7비트씩 낮은 자리부터, 맨 위 비트는 "다음 바이트 있음" */
public final class Varints {

    private Varints() {
    }

    public static int readUnsigned(ByteBuffer in) {
        return (int) read(in, 5);
    }

    /** 레코드 안의 정수 - 음수도 짧게 적는 지그재그 표기 */
    static int readInt(ByteBuffer in) {
        return (int) zigzag(read(in, 5) & 0xffffffffL);
    }

    static long readLong(ByteBuffer in) {
        return zigzag(read(in, 10));
    }

    /** 0, 1, 2, 3 → 0, -1, 1, -2 */
    public static long zigzag(long value) {
        return value >>> 1 ^ -(value & 1);
    }

    private static long read(ByteBuffer in, int maxBytes) {
        long value = 0;
        for (int i = 0; i < maxBytes; i++) {
            byte b = in.get();
            value |= (b & 0x7fL) << 7 * i;
            if (b >= 0) {
                return value;
            }
        }
        throw new InvalidRequestException("Varint is too long");
    }
}
