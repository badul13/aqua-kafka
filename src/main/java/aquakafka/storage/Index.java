package aquakafka.storage;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * 세그먼트의 색인 파일 하나 - 크기가 같은 항목이 키 순서로, 찾기는 파일에서 이진 탐색
 * 쓰기는 파티션 로그의 락 안에서, 찾기는 아무 스레드나
 */
final class Index implements AutoCloseable {

    enum Kind {
        /** 배치의 마지막 오프셋(4) → 배치의 파일 위치(4) (OffsetIndex) */
        OFFSET(".index", 8),
        /** 그때까지 가장 늦은 시각(8) → 그 시각이 든 배치의 마지막 오프셋(4) (TimeIndex) */
        TIME(".timeindex", 12);

        final String suffix;
        private final int entrySize;

        Kind(String suffix, int entrySize) {
            this.suffix = suffix;
            this.entrySize = entrySize;
        }
    }

    record Entry(long key, long value) {
    }

    /** @param last 항목이 없으면 세그먼트의 처음 */
    record Tail(int count, Entry last) {
    }

    private final Kind kind;
    /** 파일에는 오프셋을 이 값과의 차이로 저장 */
    private final long baseOffset;
    private final FileChannel channel;
    private volatile Tail tail;
    private boolean damaged;

    private Index(Kind kind, long baseOffset, FileChannel channel) {
        this.kind = kind;
        this.baseOffset = baseOffset;
        this.channel = channel;
        reset();
    }

    static Index open(Path file, Kind kind, long baseOffset) throws IOException {
        FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        Index index = new Index(kind, baseOffset, channel);
        try {
            index.load();
            return index;
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    private void load() throws IOException {
        long size = channel.size();
        int count = Math.toIntExact(size / kind.entrySize);
        if (count > 0) {
            tail = new Tail(count, entry(count - 1));
        }
        damaged = size % kind.entrySize != 0 || count > 0 && (offset(tail.last) < baseOffset
                || tail.last.key < entry(0).key);
    }

    private long offset(Entry entry) {
        return kind == Kind.OFFSET ? entry.key : entry.value;
    }

    /** 열 때 본 내용이 있을 수 없는 값 */
    boolean damaged() {
        return damaged;
    }

    Tail tail() {
        return tail;
    }

    Entry last() {
        return tail.last;
    }

    /** 키가 key 이하인 마지막 항목 - 없으면 세그먼트의 처음 */
    Entry floor(long key) throws IOException {
        Tail tail = this.tail;
        if (tail.count == 0 || key >= tail.last.key) {
            return tail.last;
        }
        Entry found = start();
        int low = 0;
        int high = tail.count - 2;
        while (low <= high) {
            int middle = low + high >>> 1;
            Entry entry = entry(middle);
            if (entry.key <= key) {
                found = entry;
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }
        return found;
    }

    private Entry start() {
        return kind == Kind.OFFSET ? new Entry(baseOffset, 0) : new Entry(-1, baseOffset);
    }

    private Entry entry(int slot) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(kind.entrySize);
        long position = (long) slot * kind.entrySize;
        while (bytes.hasRemaining()) {
            if (channel.read(bytes, position + bytes.position()) < 0) {
                throw new EOFException("색인이 기록보다 짧음");
            }
        }
        bytes.flip();
        return kind == Kind.OFFSET ? new Entry(baseOffset + bytes.getInt(), bytes.getInt())
                : new Entry(bytes.getLong(), baseOffset + bytes.getInt());
    }

    /** @param key 마지막 항목보다 큰 값 */
    void put(long key, long value) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(kind.entrySize);
        if (kind == Kind.OFFSET) {
            bytes.putInt((int) (key - baseOffset)).putInt((int) value);
        } else {
            bytes.putLong(key).putInt((int) (value - baseOffset));
        }
        bytes.flip();
        Tail before = tail;
        long position = (long) before.count * kind.entrySize;
        while (bytes.hasRemaining()) {
            channel.write(bytes, position + bytes.position());
        }
        tail = new Tail(before.count + 1, new Entry(key, value));
    }

    /** 뒤에 넣은 항목 취소 */
    void restore(Tail tail) {
        this.tail = tail;
    }

    /** offset 부터 뒤의 메시지를 가리키는 항목 제거 */
    void truncate(long offset) throws IOException {
        int count = tail.count;
        while (count > 0 && offset(entry(count - 1)) >= offset) {
            count--;
        }
        tail = new Tail(count, count == 0 ? start() : entry(count - 1));
        trim();
    }

    void reset() {
        tail = new Tail(0, start());
    }

    /** 취소한 항목을 파일에서도 제거 */
    void trim() throws IOException {
        channel.truncate((long) tail.count * kind.entrySize);
    }

    void force() throws IOException {
        channel.force(true);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
