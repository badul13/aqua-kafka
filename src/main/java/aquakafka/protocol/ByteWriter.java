package aquakafka.protocol;

import java.nio.ByteBuffer;
import java.util.Arrays;

/** 늘어나는 바이트 버퍼 - 빅 엔디언 */
public final class ByteWriter {

    private byte[] buffer = new byte[128];
    private int size;

    public int size() {
        return size;
    }

    public byte[] toByteArray() {
        return Arrays.copyOf(buffer, size);
    }

    void int8(int value) {
        grow(1);
        buffer[size++] = (byte) value;
    }

    void int16(int value) {
        int8(value >> 8);
        int8(value);
    }

    public void int32(int value) {
        int16(value >> 16);
        int16(value);
    }

    void int64(long value) {
        int32((int) (value >> 32));
        int32((int) value);
    }

    void unsignedVarint(int value) {
        while ((value & ~0x7f) != 0) {
            int8((value & 0x7f) | 0x80);
            value >>>= 7;
        }
        int8(value);
    }

    void bytes(byte[] value) {
        grow(value.length);
        System.arraycopy(value, 0, buffer, size, value.length);
        size += value.length;
    }

    void bytes(ByteBuffer value) {
        int length = value.remaining();
        grow(length);
        value.get(value.position(), buffer, size, length);
        size += length;
    }

    /** 이미 쓴 자리 덮어쓰기 - 맨 앞 전체 길이 */
    void int32At(int position, int value) {
        buffer[position] = (byte) (value >> 24);
        buffer[position + 1] = (byte) (value >> 16);
        buffer[position + 2] = (byte) (value >> 8);
        buffer[position + 3] = (byte) value;
    }

    private void grow(int more) {
        if (size + more > buffer.length) {
            buffer = Arrays.copyOf(buffer, Math.max(buffer.length * 2, size + more));
        }
    }
}
