package aquakafka.storage;

import aquakafka.protocol.ErrorCode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/**
 * 프로듀서별 마지막 배치들 - 재전송 중복과 빠진 순번 찾기 (ProducerStateManager)
 * 파일이 나뉠 때와 끌 때 .snapshot 으로 저장 - 재시작하면 그 뒤의 메시지만 다시 읽음
 * 파티션 로그의 락 안에서만 사용
 */
final class ProducerStates {

    /** 응답을 안 기다리고 보낼 수 있는 배치 수의 상한과 같음 (ProducerStateEntry.NUM_BATCHES_TO_RETAIN) */
    private static final int REMEMBERED = 5;
    /** 이만큼 조용한 프로듀서는 잊음 (producer.id.expiration.ms) */
    private static final long EXPIRATION_MILLIS = 24 * 3_600_000L;

    static final String SNAPSHOT = ".snapshot";
    private static final short SNAPSHOT_VERSION = 1;
    /** 버전(2)과 CRC(4) 다음 - CRC 는 여기부터 끝까지 */
    private static final int SNAPSHOT_BODY = 6;
    private static final int SNAPSHOT_ENTRY = 8 + 2 + 4 + 8 + 4 + 8 + 4 + 8;

    /** 이미 저장한 배치 */
    record Stored(int baseSequence, int lastSequence, long baseOffset, long maxTimestamp) {
    }

    private record State(short epoch, Deque<Stored> batches) {

        boolean expired(long now) {
            return now - batches.getLast().maxTimestamp >= EXPIRATION_MILLIS;
        }
    }

    private final Map<Long, State> states = new HashMap<>();
    /** 마지막으로 저장하거나 불러온 스냅샷의 오프셋 */
    private long savedOffset;

    /** 같은 배치를 이미 저장했으면 그 기록 */
    Optional<Stored> duplicateOf(RecordBatch batch) {
        State state = states.get(batch.producerId());
        if (state == null || state.epoch != batch.producerEpoch()) {
            return Optional.empty();
        }
        return state.batches.stream().filter(stored -> stored.baseSequence == batch.baseSequence()
                && stored.lastSequence == batch.lastSequence()).findFirst();
    }

    /** 모르는 프로듀서의 순번은 검사하지 않음 - 비교할 기록 없음 */
    void check(RecordBatch batch) {
        State state = states.get(batch.producerId());
        if (state == null) {
            return;
        }
        if (batch.producerEpoch() < state.epoch) {
            throw new BatchRejected(ErrorCode.INVALID_PRODUCER_EPOCH, "Epoch of producer " + batch.producerId()
                    + " is " + batch.producerEpoch() + ", which is < the last seen epoch " + state.epoch);
        }
        int expected = batch.producerEpoch() != state.epoch ? 0
                : state.batches.getLast().lastSequence + 1 & Integer.MAX_VALUE;
        if (batch.baseSequence() != expected) {
            throw new BatchRejected(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, "Out of order sequence number for producer "
                    + batch.producerId() + ": " + batch.baseSequence() + " (incoming seq. number), " + expected
                    + " (expected)");
        }
    }

    /** @param batch 오프셋까지 정해진 배치 - 프로듀서 번호가 없으면 무시 */
    void add(RecordBatch batch) {
        if (!batch.hasProducerId()) {
            return;
        }
        State state = states.get(batch.producerId());
        if (state == null || state.epoch != batch.producerEpoch()) {
            state = new State(batch.producerEpoch(), new ArrayDeque<>(REMEMBERED));
            states.put(batch.producerId(), state);
        }
        if (state.batches.size() == REMEMBERED) {
            state.batches.removeFirst();
        }
        state.batches.addLast(new Stored(batch.baseSequence(), batch.lastSequence(), batch.baseOffset(),
                batch.maxTimestamp()));
    }

    void removeExpired(long now) {
        states.values().removeIf(state -> state.expired(now));
    }

    /** @param offset 이 앞까지의 메시지가 반영된 상태 - 같은 자리에서 또 부르면 그대로 */
    void save(Path directory, long offset) throws IOException {
        if (offset <= savedOffset) {
            return;
        }
        ByteBuffer out = ByteBuffer.allocate(SNAPSHOT_BODY + Integer.BYTES + states.size() * SNAPSHOT_ENTRY);
        out.putShort(SNAPSHOT_VERSION).putInt(0).putInt(states.size());
        states.forEach((producerId, state) -> {
            Stored last = state.batches.getLast();
            int offsetDelta = last.lastSequence - last.baseSequence & Integer.MAX_VALUE;
            // 뒤의 둘은 트랜잭션 자리 - 없음
            out.putLong(producerId).putShort(state.epoch).putInt(last.lastSequence)
                    .putLong(last.baseOffset + offsetDelta).putInt(offsetDelta).putLong(last.maxTimestamp)
                    .putInt(-1).putLong(-1);
        });
        out.putInt(Short.BYTES, checksum(out));
        Files.write(directory.resolve(Segment.fileName(offset, SNAPSHOT)), out.array());
        savedOffset = offset;
    }

    private static int checksum(ByteBuffer snapshot) {
        CRC32C crc = new CRC32C();
        crc.update(snapshot.slice(SNAPSHOT_BODY, snapshot.capacity() - SNAPSHOT_BODY));
        return (int) crc.getValue();
    }

    /**
     * 남아 있는 스냅샷 중 쓸 수 있는 가장 최근 것 - 로그 범위를 벗어난 것과 깨진 것은 삭제
     *
     * @param segments 세그먼트들의 첫 오프셋
     * @return 여기부터의 메시지를 add 로 이어서 반영
     */
    long load(Path directory, Set<Long> segments, long startOffset, long endOffset, long now) throws IOException {
        TreeSet<Long> snapshots = new TreeSet<>();
        try (Stream<Path> files = Files.list(directory)) {
            files.map(file -> file.getFileName().toString()).filter(name -> name.endsWith(SNAPSHOT))
                    .forEach(name -> snapshots.add(Segment.offsetOf(name)));
        }
        Long latest = snapshots.isEmpty() ? null : snapshots.last();
        for (Long offset : Set.copyOf(snapshots)) {
            boolean stray = !segments.contains(offset) && !offset.equals(latest);
            if (stray || offset <= startOffset || offset > endOffset) {
                delete(directory, offset);
                snapshots.remove(offset);
            }
        }
        for (long offset : snapshots.descendingSet()) {
            if (read(Files.readAllBytes(directory.resolve(Segment.fileName(offset, SNAPSHOT))), now)) {
                savedOffset = offset;
                return offset;
            }
            delete(directory, offset);
        }
        savedOffset = startOffset;
        return startOffset;
    }

    /** offset 뒤의 것을 잊음 - 잘라 낸 메시지의 스냅샷도 삭제, 이어서 load 로 되살림 */
    void forgetAfter(Path directory, long offset) throws IOException {
        states.clear();
        savedOffset = 0;
        try (Stream<Path> files = Files.list(directory)) {
            for (String name : files.map(file -> file.getFileName().toString())
                    .filter(name -> name.endsWith(SNAPSHOT)).toList()) {
                if (Segment.offsetOf(name) > offset) {
                    delete(directory, Segment.offsetOf(name));
                }
            }
        }
    }

    /** 디스크까지 - 달라진 것이 없어 저장하지 않은 자리면 생략 */
    static void force(Path directory, long offset) throws IOException {
        Path snapshot = directory.resolve(Segment.fileName(offset, SNAPSHOT));
        if (Files.exists(snapshot)) {
            Disk.force(snapshot);
        }
    }

    static void delete(Path directory, long offset) throws IOException {
        Files.deleteIfExists(directory.resolve(Segment.fileName(offset, SNAPSHOT)));
    }

    /** @return 쓰다가 꺼진 파일이면 false */
    private boolean read(byte[] bytes, long now) {
        ByteBuffer in = ByteBuffer.wrap(bytes);
        if (bytes.length < SNAPSHOT_BODY + Integer.BYTES || in.getShort() != SNAPSHOT_VERSION
                || in.getInt() != checksum(in)) {
            return false;
        }
        for (int left = in.getInt(); left > 0; left--) {
            long producerId = in.getLong();
            short epoch = in.getShort();
            int lastSequence = in.getInt();
            long lastOffset = in.getLong();
            int offsetDelta = in.getInt();
            long timestamp = in.getLong();
            in.getInt();
            in.getLong();
            State state = new State(epoch, new ArrayDeque<>(REMEMBERED));
            state.batches.add(new Stored(lastSequence - offsetDelta & Integer.MAX_VALUE, lastSequence,
                    lastOffset - offsetDelta, timestamp));
            if (!state.expired(now)) {
                states.put(producerId, state);
            }
        }
        return true;
    }
}
