package aquakafka.storage;

import aquakafka.protocol.ErrorCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class PartitionLogTest {

    private static final int ALL = Integer.MAX_VALUE;

    @TempDir
    private Path data;
    private PartitionLog log;

    @BeforeEach
    void open() throws IOException {
        log = PartitionLog.open(data, "t", 0);
    }

    @AfterEach
    void close() throws IOException {
        log.close();
    }

    private void reopen() throws IOException {
        log.close();
        open();
    }

    private Path file() {
        return data.resolve("t-0").resolve("00000000000000000000.log");
    }

    private long append(ByteBuffer batch) throws IOException {
        return log.append(BatchValidator.single(batch, 13), 0).baseOffset();
    }

    private ErrorCode rejection(ByteBuffer batch) {
        return assertThrows(BatchRejected.class, () -> append(batch)).error();
    }

    /** 배치마다 [첫 오프셋, 마지막 오프셋] */
    private List<List<Long>> ranges(long offset, int maxBytes) throws IOException {
        ByteBuffer records = log.read(offset, maxBytes, true).records();
        List<List<Long>> ranges = new ArrayList<>();
        for (RecordBatch batch = RecordBatch.next(records); batch != null; batch = RecordBatch.next(records)) {
            assertTrue(batch.intact());
            ranges.add(List.of(batch.baseOffset(), batch.lastOffset()));
        }
        return ranges;
    }

    @Test
    void 오프셋은_이어지고_읽기는_그_오프셋이_든_배치부터() throws IOException {
        assertEquals(0, append(Batches.of(1, "a", "b", "c")));
        assertEquals(3, append(Batches.of(1, "d")));
        assertEquals(4, append(Batches.gzip(1, "e", "f")));
        assertEquals(List.of(List.of(0L, 2L), List.of(3L, 3L), List.of(4L, 5L)), ranges(1, ALL));
        assertEquals(List.of(List.of(4L, 5L)), ranges(5, ALL));
        assertEquals(List.of(), ranges(6, ALL));
        assertNull(log.read(7, ALL, true));
        assertNull(log.read(-1, ALL, true));
    }

    @Test
    void 색인이_건너뛴_배치도_찾음() throws IOException {
        for (int i = 0; i < 2000; i++) {
            assertEquals(i * 2L, append(Batches.of(i * 10L, "x", "y")));
        }
        for (int round = 0; round < 2; round++) {
            for (long offset = 0; offset < 4000; offset += 7) {
                assertEquals(offset / 2 * 2, ranges(offset, 1).getFirst().getFirst());
                long timestamp = offset / 2 * 10 + offset % 2;
                assertEquals(new PartitionLog.TimestampOffset(timestamp, offset, 0), log.firstSince(timestamp));
            }
            reopen();
        }
    }

    @Test
    void 상한보다_큰_배치는_요청할_때만_온전히() throws IOException {
        append(Batches.of(1, "x".repeat(100)));
        assertEquals(0, log.read(0, 10, false).records().remaining());
        assertEquals(List.of(List.of(0L, 0L)), ranges(0, 10));
    }

    @Test
    void 재시작_후_이어_쓰기() throws IOException {
        append(Batches.from(7, 0, "a", "b"));
        byte[] before = Files.readAllBytes(file());
        reopen();
        assertEquals(2, log.endOffset());
        assertEquals(0, append(Batches.from(7, 0, "a", "b")), "재전송 - 재시작 전 기록으로 걸러냄");
        assertEquals(2, append(Batches.from(7, 2, "c")));
        assertArrayEquals(before, Arrays.copyOf(Files.readAllBytes(file()), before.length));
    }

    @Test
    void 쓰다_만_끝부분은_잘라_냄() throws IOException {
        append(Batches.of(1, "a"));
        int whole = (int) Files.size(file());
        append(Batches.of(1, "b"));
        byte[] bytes = Files.readAllBytes(file());
        log.close();
        for (int length = whole; length < bytes.length; length++) {
            Files.write(file(), Arrays.copyOf(bytes, length));
            open();
            assertEquals(1, log.endOffset());
            assertEquals(whole, Files.size(file()));
            log.close();
        }
        Files.write(file(), new byte[500], StandardOpenOption.APPEND);
        open();
        assertEquals(1, append(Batches.of(1, "c")));
    }

    @Test
    void 바이트_하나만_바뀌어도_그_배치부터_버림() throws IOException {
        append(Batches.of(1, "a"));
        long whole = Files.size(file());
        append(Batches.of(1, "b"));
        log.close();
        byte[] bytes = Files.readAllBytes(file());
        bytes[bytes.length - 2] ^= 1;
        Files.write(file(), bytes);
        open();
        assertEquals(1, log.endOffset());
        assertEquals(whole, Files.size(file()));
    }

    @Test
    void 메시지가_없으면_파일도_없음() {
        assertEquals(0, log.endOffset());
        assertFalse(Files.exists(file()));
    }

    @Test
    void 가장_늦은_시각은_레코드_기준으로_저장() throws IOException {
        ByteBuffer batch = Batches.seal(Batches.of(1000, "a", "b").putLong(35, 9999));
        byte[] sent = batch.array().clone();
        append(batch);
        assertArrayEquals(sent, batch.array(), "요청 원본은 그대로");
        assertEquals(new PartitionLog.TimestampOffset(1001, 1, 0), log.latest());
        reopen();
        assertEquals(1, log.read(0, ALL, true).endOffset() - 1);
    }

    @Test
    void 시각으로_찾기() throws IOException {
        assertNull(log.latest());
        assertNull(log.firstSince(0));
        append(Batches.of(5000, "a", "b"));
        append(Batches.gzip(1000, "c", "d"));
        append(Batches.of(7000, "e"));
        assertEquals(0, log.firstSince(0).offset());
        assertEquals(1, log.firstSince(5001).offset());
        assertEquals(4, log.firstSince(5002).offset());
        assertNull(log.firstSince(7001));
        assertEquals(4, log.latest().offset());
    }

    @Test
    void 순번이_빠지면_거절() throws IOException {
        append(Batches.from(7, 0, "a"));
        assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, rejection(Batches.from(7, 2, "c")));
        assertEquals(1, log.endOffset());
        assertEquals(1, append(Batches.from(7, 1, "b")));
    }

    @Test
    void 여러_스레드가_써도_오프셋은_하나씩() throws Exception {
        Set<Long> offsets = ConcurrentHashMap.newKeySet();
        try (ExecutorService threads = Executors.newFixedThreadPool(5)) {
            List<Future<?>> done = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                done.add(threads.submit((Callable<Void>) () -> {
                    for (int n = 0; n < 500; n++) {
                        assertTrue(offsets.add(append(Batches.of(n, "v", "w"))));
                    }
                    return null;
                }));
            }
            done.add(threads.submit((Callable<Void>) () -> {
                // 쓰는 중에 읽어도 온전한 배치만, 빠짐없이
                for (long next = 0; next < 4000; ) {
                    for (List<Long> range : ranges(next, 10_000)) {
                        assertEquals(next, range.getFirst());
                        next = range.getLast() + 1;
                    }
                }
                return null;
            }));
            for (Future<?> one : done) {
                one.get();
            }
        }
        assertEquals(2000, offsets.size());
        assertEquals(4000, log.endOffset());
    }
}
