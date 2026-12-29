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
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class PartitionLogTest {

    private static final int ALL = Integer.MAX_VALUE;
    /** 정상 종료 뒤의 기동 */
    private static final long CLEAN = Long.MAX_VALUE;
    private static final UUID TOPIC_ID = new UUID(1, 1);

    @TempDir
    private Path data;
    private final ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    private LogConfig config = LogConfig.DEFAULT;
    private PartitionLog log;

    @BeforeEach
    void open() throws IOException {
        open(0);
    }

    private void open(long recoveryPoint) throws IOException {
        log = PartitionLog.open(folder(), TOPIC_ID, config, recoveryPoint, background);
    }

    @AfterEach
    void close() throws IOException {
        log.close();
        background.shutdownNow();
    }

    private void reopen() throws IOException {
        reopen(CLEAN);
    }

    /** @param recoveryPoint CLEAN 이 아니면 갑자기 꺼진 것으로 보고 여기부터 다시 검사 */
    private void reopen(long recoveryPoint) throws IOException {
        log.close();
        open(recoveryPoint);
    }

    /** 파일 크기와 보관 기준을 작게 */
    private void limit(int segmentBytes, long retentionBytes, long retentionMillis) throws IOException {
        config = new LogConfig(segmentBytes, LogConfig.DEFAULT.rollMillis(), retentionBytes, retentionMillis,
                LogConfig.DEFAULT.retentionCheckMillis(), 200, FlushConfig.DEFAULT);
        reopen();
    }

    private Path folder() {
        return data.resolve("t-0");
    }

    private Path file() {
        return file(0, ".log");
    }

    private Path file(long offset, String suffix) {
        return folder().resolve(Segment.fileName(offset, suffix));
    }

    /** suffix 로 끝나는 파일들의 오프셋 */
    private List<Long> files(String suffix) throws IOException {
        try (Stream<Path> files = Files.list(folder())) {
            return files.map(file -> file.getFileName().toString()).filter(name -> name.endsWith(suffix))
                    .map(name -> Long.parseLong(name.substring(0, 20))).sorted().toList();
        }
    }

    private Map<String, List<Byte>> contents() throws IOException {
        Map<String, List<Byte>> contents = new TreeMap<>();
        try (Stream<Path> files = Files.list(folder())) {
            for (Path file : files.toList()) {
                List<Byte> bytes = new ArrayList<>();
                for (byte one : Files.readAllBytes(file)) {
                    bytes.add(one);
                }
                contents.put(file.getFileName().toString(), bytes);
            }
        }
        return contents;
    }

    /** 파일마다 배치 셋 - 배치 하나가 메시지 하나 */
    private void fillThreePerFile(int batches) throws IOException {
        limit(Batches.of(0, "x").capacity() * 3, -1, -1);
        for (int i = 0; i < batches; i++) {
            assertEquals(i, append(Batches.of(i * 10L, "x")));
        }
    }

    /** 처음부터 끝까지 이어서 읽은 오프셋 */
    private List<Long> readAll() throws IOException {
        List<Long> offsets = new ArrayList<>();
        for (long next = log.startOffset(); next < log.endOffset(); next = offsets.getLast() + 1) {
            ranges(next, ALL).forEach(range -> offsets.addAll(range.getFirst().equals(range.getLast())
                    ? List.of(range.getFirst()) : range));
        }
        return offsets;
    }

    private static List<Long> offsets(ByteBuffer records) {
        List<Long> offsets = new ArrayList<>();
        for (RecordBatch batch : RecordBatch.all(records)) {
            offsets.addAll(between(batch.baseOffset(), batch.lastOffset() + 1));
        }
        return offsets;
    }

    private static List<Long> between(long from, long to) {
        return LongStream.range(from, to).boxed().toList();
    }

    private long append(ByteBuffer batch) throws IOException {
        return log.append(BatchValidator.single(batch, 13), 0).baseOffset();
    }

    private ErrorCode rejection(ByteBuffer batch) {
        return assertThrows(BatchRejected.class, () -> append(batch)).error();
    }

    /** 배치마다 [첫 오프셋, 마지막 오프셋] */
    private List<List<Long>> ranges(long offset, int maxBytes) throws IOException {
        ByteBuffer records = log.read(offset, maxBytes, true).orElseThrow().records();
        List<List<Long>> ranges = new ArrayList<>();
        for (RecordBatch batch : RecordBatch.all(records)) {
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
        assertTrue(log.read(7, ALL, true).isEmpty());
        assertTrue(log.read(-1, ALL, true).isEmpty());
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
                assertEquals(new PartitionLog.TimestampOffset(timestamp, offset, 0), log.firstSince(timestamp).orElseThrow());
            }
            reopen();
        }
    }

    @Test
    void 상한보다_큰_배치는_요청할_때만_온전히() throws IOException {
        append(Batches.of(1, "x".repeat(100)));
        assertEquals(0, log.read(0, 10, false).orElseThrow().records().remaining());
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
        assertEquals(new PartitionLog.TimestampOffset(1001, 1, 0), log.latest().orElseThrow());
        reopen();
        assertEquals(1, log.read(0, ALL, true).orElseThrow().endOffset() - 1);
    }

    @Test
    void 시각으로_찾기() throws IOException {
        assertTrue(log.latest().isEmpty());
        assertTrue(log.firstSince(0).isEmpty());
        append(Batches.of(5000, "a", "b"));
        append(Batches.gzip(1000, "c", "d"));
        append(Batches.of(7000, "e"));
        assertEquals(0, log.firstSince(0).orElseThrow().offset());
        assertEquals(1, log.firstSince(5001).orElseThrow().offset());
        assertEquals(4, log.firstSince(5002).orElseThrow().offset());
        assertTrue(log.firstSince(7001).isEmpty());
        assertEquals(4, log.latest().orElseThrow().offset());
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

    @Test
    void 파일이_차면_새_파일로() throws IOException {
        fillThreePerFile(8);
        assertEquals(List.of(0L, 3L, 6L), files(".log"));
        assertEquals(List.of(0L, 3L, 6L), files(".index"));
        assertEquals(List.of(0L, 3L, 6L), files(".timeindex"));
        assertEquals(List.of(3L, 6L), files(".snapshot"));
        assertEquals(List.of(List.of(1L, 1L), List.of(2L, 2L)), ranges(1, ALL), "한 번에 한 파일까지만");
        for (long recoveryPoint : new long[] {CLEAN, 0, 4, 8}) {
            reopen(recoveryPoint);
            assertEquals(between(0, 8), readAll());
            for (int i = 0; i < 8; i++) {
                assertEquals(i, log.firstSince(i * 10L - 5).orElseThrow().offset());
            }
            assertEquals(7, log.latest().orElseThrow().offset());
        }
        assertEquals(8, append(Batches.of(80, "x")));
        assertEquals(9, append(Batches.of(90, "x")));
        assertEquals(List.of(0L, 3L, 6L, 9L), files(".log"));
    }

    @Test
    void 첫_메시지보다_일주일_늦은_메시지는_새_파일에() throws IOException {
        long week = LogConfig.DEFAULT.rollMillis();
        append(Batches.of(1000, "a"));
        append(Batches.of(1000 + week, "b"));
        assertEquals(List.of(0L), files(".log"));
        reopen();
        append(Batches.of(1001 + week, "c"));
        assertEquals(List.of(0L, 2L), files(".log"));
    }

    @Test
    void 파일_하나보다_큰_배치는_거절() throws IOException {
        limit(100, -1, -1);
        assertEquals(ErrorCode.RECORD_LIST_TOO_LARGE, rejection(Batches.of(1, "x".repeat(100))));
    }

    @Test
    void 깨진_파일_뒤의_파일은_버림() throws IOException {
        fillThreePerFile(11);
        log.close();
        byte[] bytes = Files.readAllBytes(file(3, ".log"));
        bytes[bytes.length - 2] ^= 1;
        Files.write(file(3, ".log"), bytes);
        open(3);
        assertEquals(5, log.endOffset());
        assertEquals(between(0, 5), readAll());
        assertEquals(List.of(0L, 3L), files(".log"));
        assertEquals(List.of(0L, 3L), files(".index"));
        assertEquals(5, append(Batches.of(1, "x")));
        reopen(0);
        assertEquals(between(0, 6), readAll());
    }

    @Test
    void 중간_파일이_통째로_짧아져도_이어진_데까지만() throws IOException {
        fillThreePerFile(8);
        log.close();
        Files.write(file(3, ".log"), Arrays.copyOf(Files.readAllBytes(file(3, ".log")),
                Batches.of(0, "x").capacity() * 2));
        open(0);
        assertEquals(between(0, 5), readAll());
        assertEquals(List.of(0L, 3L), files(".log"));
    }

    @Test
    void 디스크에_쓴_자리_앞은_다시_읽지_않음() throws IOException {
        fillThreePerFile(8);
        log.close();
        byte[] bytes = Files.readAllBytes(file());
        bytes[bytes.length - 2] ^= 1;
        Files.write(file(), bytes);
        for (long recoveryPoint : new long[] {CLEAN, 3}) {
            open(recoveryPoint);
            assertEquals(8, log.endOffset());
            log.close();
        }
        open(2);
        assertEquals(2, log.endOffset());
    }

    private void flushing(FlushConfig flush) throws IOException {
        config = new LogConfig(config.segmentBytes(), config.rollMillis(), config.retentionBytes(),
                config.retentionMillis(), config.retentionCheckMillis(), config.indexIntervalBytes(), flush);
        reopen();
    }

    @Test
    void 정한_만큼_쌓일_때마다_디스크로() throws IOException {
        flushing(new FlushConfig(3, FlushConfig.NEVER, FlushConfig.NEVER));
        List<Long> flushed = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            append(Batches.of(1, "a", "b"));
            flushed.add(log.recoveryPoint());
        }
        assertEquals(List.of(0L, 4L, 4L, 8L), flushed);
    }

    @Test
    void 리더에게서_받은_메시지도_정한_만큼_쌓이면_디스크로() throws IOException {
        fillThreePerFile(5);
        flushing(new FlushConfig(2, FlushConfig.NEVER, FlushConfig.NEVER));
        try (PartitionLog copy = PartitionLog.open(data.resolve("copy-0"), TOPIC_ID, config, 0, background)) {
            copy.appendCopied(log.read(0, ALL, true).orElseThrow().records(), 0);
            assertEquals(3, copy.recoveryPoint());
            copy.appendCopied(log.read(3, 1, true).orElseThrow().records(), 0);
            assertEquals(4, copy.endOffset());
            assertEquals(3, copy.recoveryPoint());
        }
    }

    @Test
    void 정한_시간이_지나야_디스크로() throws IOException {
        flushing(new FlushConfig(FlushConfig.NEVER, 60_000, 1000));
        append(Batches.of(1, "a"));
        log.flushIfStale(System.currentTimeMillis());
        assertEquals(0, log.recoveryPoint());
        log.flushIfStale(System.currentTimeMillis() + 60_000);
        assertEquals(1, log.recoveryPoint());
    }

    @Test
    void 색인은_다시_만들어도_같은_내용() throws IOException {
        limit(5000, -1, -1);
        for (int i = 0; i < 500; i++) {
            append(Batches.of(i % 7 == 0 ? 0 : i * 10L, "x", "y"));
        }
        log.close();
        Map<String, List<Byte>> before = contents();
        assertTrue(before.get("00000000000000000000.index").size() > 8);
        open(0);
        log.close();
        assertEquals(before, contents(), "전부 다시 검사");
        Files.delete(file(0, ".index"));
        Files.write(file(0, ".timeindex"), new byte[5]);
        open(CLEAN);
        log.close();
        assertEquals(before, contents(), "색인만 없거나 깨짐");
    }

    @Test
    void 어디서_끊겨도_앞에서부터_이어진_메시지() throws IOException {
        fillThreePerFile(7);
        log.close();
        byte[] whole = Files.readAllBytes(file(3, ".log"));
        int batch = whole.length / 3;
        Map<Path, byte[]> saved = new TreeMap<>();
        try (Stream<Path> files = Files.list(folder())) {
            for (Path path : files.toList()) {
                saved.put(path, Files.readAllBytes(path));
            }
        }
        for (int length = 0; length < whole.length; length++) {
            for (Map.Entry<Path, byte[]> one : saved.entrySet()) {
                Files.write(one.getKey(), one.getValue());
            }
            Files.write(file(3, ".log"), Arrays.copyOf(whole, length));
            open(3);
            assertEquals(between(0, 3 + length / batch), readAll());
            log.close();
        }
    }

    @Test
    void 지우다_꺼진_파일과_짝_없는_색인은_기동할_때_정리() throws IOException {
        fillThreePerFile(4);
        log.close();
        Files.write(file(90, ".log.deleted"), new byte[10]);
        Files.write(file(90, ".index"), new byte[8]);
        open(CLEAN);
        assertEquals(List.of(0L, 3L), files(".index"));
        assertEquals(List.of(), files(".deleted"));
        assertEquals(between(0, 4), readAll());
    }

    @Test
    void 보관_크기를_넘기면_오래된_파일부터_삭제() throws IOException {
        int batch = Batches.of(0, "x").capacity();
        fillThreePerFile(10);
        limit(batch * 3, batch * 5, -1);
        PartitionLog.Slice before = log.read(0, ALL, true).orElseThrow();
        assertEquals(1, log.deleteOld(0), "10개에서 3개를 지우면 7개, 하나 더 지우면 5개보다 적음");
        assertEquals(0, log.deleteOld(0));
        assertEquals(3, log.startOffset());
        assertEquals(between(3, 10), readAll());
        assertTrue(log.read(2, ALL, true).isEmpty());
        assertEquals(3, log.firstSince(0).orElseThrow().offset());
        assertEquals(batch * 3, before.records().remaining());
        assertEquals(List.of(0L), files(".log.deleted"));
        reopen();
        assertEquals(List.of(), files(".deleted"));
        assertEquals(3, log.startOffset());
        assertEquals(10, append(Batches.of(1, "x")));
    }

    @Test
    void 보관_시간이_지난_파일만_삭제() throws IOException {
        int batch = Batches.of(0, "x").capacity();
        fillThreePerFile(8);
        limit(batch * 3, -1, 100);
        assertEquals(0, log.deleteOld(120), "첫 파일의 가장 늦은 시각 20");
        assertEquals(1, log.deleteOld(121));
        assertEquals(3, log.startOffset());
    }

    @Test
    void 전부_지워도_오프셋은_이어짐() throws IOException {
        int batch = Batches.of(0, "x").capacity();
        fillThreePerFile(8);
        limit(batch * 3, -1, 100);
        assertEquals(3, log.deleteOld(1000));
        for (long recoveryPoint : new long[] {CLEAN, 0}) {
            assertEquals(0, log.deleteOld(5000));
            assertEquals(8, log.startOffset());
            assertEquals(8, log.endOffset());
            assertEquals(List.of(8L), files(".log"));
            assertTrue(log.latest().isEmpty());
            assertEquals(0, log.read(8, ALL, true).orElseThrow().records().remaining());
            reopen(recoveryPoint);
        }
        assertEquals(8, append(Batches.of(1, "x")));
        assertEquals(between(8, 9), readAll());
    }

    @Test
    void 시각이_없는_메시지는_저장한_때부터() throws IOException {
        limit(1000, -1, 60_000);
        append(Batches.seal(Batches.of(-1, "x").putLong(35, -1)));
        long now = System.currentTimeMillis();
        assertEquals(0, log.deleteOld(now));
        assertEquals(1, log.deleteOld(now + 70_000));
    }

    @Test
    void 프로듀서_순번은_스냅샷과_그_뒤의_메시지에서() throws IOException {
        limit(Batches.from(7, 0, "x").capacity() * 3, -1, -1);
        for (int i = 0; i < 5; i++) {
            append(Batches.from(7, i, "x"));
        }
        append(Batches.from(8, 0, "x"));
        for (long recoveryPoint : new long[] {CLEAN, 0}) {
            reopen(recoveryPoint);
            assertEquals(4, append(Batches.from(7, 4, "x")), "재전송");
            assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, rejection(Batches.from(7, 9, "x")));
        }
        log.close();
        // 깨진 스냅샷 - 앞의 것과 메시지로 복구
        byte[] snapshot = Files.readAllBytes(file(6, ".snapshot"));
        snapshot[snapshot.length - 1] ^= 1;
        Files.write(file(6, ".snapshot"), snapshot);
        open(CLEAN);
        assertEquals(4, append(Batches.from(7, 4, "x")));
        assertEquals(6, append(Batches.from(7, 5, "x")));
    }

    @Test
    void 하루_조용한_프로듀서는_잊음() throws IOException {
        append(Batches.from(7, 0, "x"));
        log.removeExpiredProducers(Batches.NOW + 24 * 3_600_000L - 1);
        assertEquals(0, append(Batches.from(7, 0, "x")));
        log.removeExpiredProducers(Batches.NOW + 24 * 3_600_000L);
        assertEquals(1, append(Batches.from(7, 0, "x")));
    }

    @Test
    void 쓰고_지우는_동안에도_읽기는_끊김_없이() throws Exception {
        limit(3000, 9000, -1);
        try (ExecutorService threads = Executors.newFixedThreadPool(3)) {
            Future<?> writer = threads.submit((Callable<Void>) () -> {
                for (int n = 0; n < 5000; n++) {
                    append(Batches.of(n, "v"));
                }
                return null;
            });
            Future<?> cleaner = threads.submit((Callable<Void>) () -> {
                while (!writer.isDone()) {
                    log.deleteOld(0);
                }
                return null;
            });
            Future<?> reader = threads.submit((Callable<Void>) () -> {
                for (long next = 0; next < 5000; ) {
                    PartitionLog.Slice slice = log.read(next, 1000, true).orElseThrow();
                    if (slice == null) {
                        // 읽기 전에 지워짐
                        assertTrue(log.startOffset() > next);
                        next = log.startOffset();
                        continue;
                    }
                    for (RecordBatch batch : RecordBatch.all(slice.records())) {
                        assertTrue(batch.intact());
                        assertEquals(next, batch.baseOffset());
                        next = batch.lastOffset() + 1;
                    }
                }
                return null;
            });
            writer.get();
            cleaner.get();
            reader.get();
        }
        assertTrue(log.startOffset() > 0);
        reopen(0);
        assertEquals(between(log.startOffset(), 5000), readAll());
    }

    // ── 리더 따라가기 ────────────────────────────────────

    /** 리더 교체 횟수가 epoch 일 때의 메시지 하나 */
    private void appendIn(int epoch, String value) throws IOException {
        log.append(BatchValidator.single(Batches.of(1, value), 13), epoch);
    }

    private static PartitionLog.EpochEnd end(int epoch, long offset) {
        return new PartitionLog.EpochEnd(epoch, offset);
    }

    @Test
    void 리더에게서_받은_배치는_바이트까지_그대로() throws IOException {
        fillThreePerFile(7);
        try (PartitionLog copy = PartitionLog.open(data.resolve("copy-0"), TOPIC_ID, config, 0, background)) {
            while (copy.endOffset() < log.endOffset()) {
                copy.appendCopied(log.read(copy.endOffset(), 200, true).orElseThrow().records(), 0);
            }
            for (long file : files(".log")) {
                assertArrayEquals(Files.readAllBytes(file(file, ".log")),
                        Files.readAllBytes(data.resolve("copy-0").resolve(Segment.fileName(file, ".log"))));
            }
            ByteBuffer skipped = log.read(0, ALL, true).orElseThrow().records();
            assertThrows(IOException.class, () -> copy.appendCopied(skipped, 0));
        }
    }

    @Test
    void 깨진_채로_받은_배치는_저장하지_않음() throws IOException {
        append(Batches.of(1, "hello"));
        ByteBuffer records = log.read(0, ALL, true).orElseThrow().records();
        ByteBuffer broken = ByteBuffer.allocate(records.remaining()).put(records.duplicate()).flip();
        broken.put(broken.limit() - 2, (byte) 'x');
        try (PartitionLog copy = PartitionLog.open(data.resolve("copy-0"), TOPIC_ID, config, 0, background)) {
            assertThrows(BatchRejected.class, () -> copy.appendCopied(broken, 0));
            assertEquals(0, copy.endOffset());
        }
    }

    @Test
    void 끝을_잘라_내면_없던_것처럼_이어_쓰고_재시작해도_같음() throws IOException {
        for (long cut : new long[] {10, 9, 7, 6, 4, 1, 0}) {
            log.close();
            for (Path file : Files.isDirectory(folder()) ? Files.list(folder()).toList() : List.<Path>of()) {
                Files.delete(file);
            }
            open(0);
            fillThreePerFile(10);
            assertEquals(cut < 10, log.truncateTo(cut));
            assertEquals(cut, log.endOffset());
            assertEquals(between(0, cut), readAll(), "자른 자리 " + cut);
            assertEquals(cut == 0 ? Optional.empty() : Optional.of((cut - 1) * 10),
                    log.latest().map(PartitionLog.TimestampOffset::timestamp));
            for (long next = cut; next < 12; next++) {
                assertEquals(next, append(Batches.of(next * 10, "y")));
            }
            assertEquals(between(0, 12), readAll());
            for (long offset = 0; offset < 12; offset++) {
                assertEquals(offset, log.firstSince(offset * 10).orElseThrow().offset());
            }
            reopen(cut % 2 == 0 ? CLEAN : 0);
            assertEquals(between(0, 12), readAll());
        }
    }

    @Test
    void 여러_메시지가_든_배치의_중간은_배치째로_잘라_냄() throws IOException {
        append(Batches.of(1, "a", "b"));
        append(Batches.of(5, "c", "d", "e"));
        assertTrue(log.truncateTo(3));
        assertEquals(2, log.endOffset());
        assertEquals(2, append(Batches.of(9, "f")));
    }

    @Test
    void 잘라_낸_메시지의_프로듀서_순번은_잊음() throws IOException {
        append(Batches.from(7, 0, "a"));
        append(Batches.from(7, 1, "b"));
        log.truncateTo(1);
        // 1번이 없던 것이 됐으니 다시 받아야 함 - 중복으로 보면 메시지를 잃음
        assertEquals(1, append(Batches.from(7, 1, "b")));
        assertEquals(2, append(Batches.from(7, 2, "c")));
    }

    @Test
    void 앞을_모두_버리고_다른_자리부터() throws IOException {
        fillThreePerFile(7);
        log.restartAt(100);
        assertEquals(List.of(100L, 100L), List.of(log.startOffset(), log.endOffset()));
        assertEquals(100, append(Batches.of(1, "x")));
        reopen();
        assertEquals(List.of(100L), readAll());
        assertEquals(List.of(100L), files(".log"));
    }

    @Test
    void 리더_교체마다_시작한_자리로_어긋난_곳을_찾음() throws IOException {
        appendIn(1, "a");
        appendIn(1, "b");
        appendIn(4, "c");
        for (int start = 0; start < 3; start++) {
            assertEquals(end(-1, -1), log.endOf(5));
            assertEquals(end(4, 3), log.endOf(4));
            assertEquals(end(1, 2), log.endOf(3));
            assertEquals(end(1, 2), log.endOf(1));
            assertEquals(end(0, 0), log.endOf(0));
            assertEquals(List.of(1, 1, 4), List.of(log.epochAt(0), log.epochAt(1), log.epochAt(2)));
            log.close();
            if (start == 1) {
                // 파일이 없으면 메시지에 적힌 횟수로 다시 만듦
                Files.delete(folder().resolve(LeaderEpochs.CHECKPOINT));
            }
            open(CLEAN);
        }
        assertEquals(List.of("0", "2", "1 0", "4 2"), Files.readAllLines(folder().resolve(LeaderEpochs.CHECKPOINT)));
        log.truncateTo(2);
        assertEquals(1, log.lastEpoch());
        // 메시지 없이 지나간 임기는 같은 자리의 다음 것으로 대신
        log.beginEpoch(6);
        appendIn(7, "d");
        assertEquals(end(1, 2), log.endOf(6));
        assertEquals(end(7, 3), log.endOf(7));
    }

    @Test
    void 두_로그가_갈라진_자리를_찾아_맞춤() throws IOException {
        // 리더 - 횟수 0 의 메시지 둘, 2 는 둘, 5 는 하나
        for (int epoch : List.of(0, 0, 2, 2, 5)) {
            appendIn(epoch, "leader " + epoch);
        }
        assertTrue(log.divergence(0, 2).isEmpty());
        assertTrue(log.divergence(5, 5).isEmpty());
        assertEquals(end(0, 2), log.divergence(0, 3).orElseThrow());
        assertEquals(end(2, 4), log.divergence(4, 4).orElseThrow());
        assertFalse(log.divergence(6, 5).orElseThrow().known());
        // 옛 리더 - 0 을 셋 받고, 1 과 3 에서 리더였음
        try (PartitionLog old = PartitionLog.open(data.resolve("copy-0"), TOPIC_ID, config, 0, background)) {
            for (int epoch : List.of(0, 0, 0, 1, 3)) {
                old.append(BatchValidator.single(Batches.of(1, "old " + epoch), 13), epoch);
            }
            // 확정된 것이 있었는지와 상관없이, 물어볼 때마다 한 걸음씩 같은 데까지
            List<Long> ends = new ArrayList<>();
            Optional<PartitionLog.EpochEnd> shared = log.divergence(old.lastEpoch(), old.endOffset());
            while (shared.isPresent()) {
                old.truncateTo(old.commonEnd(shared.get()));
                ends.add(old.endOffset());
                shared = log.divergence(old.lastEpoch(), old.endOffset());
            }
            assertEquals(List.of(4L, 2L), ends);
            old.appendCopied(log.read(2, ALL, true).orElseThrow().records(), 5);
            assertEquals(List.of(5, 5L), List.of(old.lastEpoch(), old.endOffset()));
        }
    }

    @Test
    void 아무것도_못_쓰고_물러난_횟수도_잘라_냄() throws IOException {
        appendIn(0, "a");
        log.beginEpoch(3);
        assertEquals(3, log.lastEpoch());
        // 새 리더는 3 을 모르고 0 의 끝도 같음 - 메시지는 그대로
        assertFalse(log.truncateTo(log.commonEnd(end(0, 1))));
        assertEquals(List.of(0, 1L), List.of(log.lastEpoch(), log.endOffset()));
    }

    @Test
    void 첫_메시지_전에_바뀐_리더는_폴더_없이_기억만() throws IOException {
        log.beginEpoch(2);
        assertFalse(Files.exists(folder()));
        assertEquals(end(2, 0), log.endOf(2));
        appendIn(2, "a");
        assertEquals(List.of("0", "1", "2 0"), Files.readAllLines(folder().resolve(LeaderEpochs.CHECKPOINT)));
    }

    @Test
    void 따라가는_리더보다_나중_리더의_배치는_받지_않음() throws IOException {
        appendIn(1, "a");
        appendIn(2, "b");
        try (PartitionLog copy = PartitionLog.open(data.resolve("copy-0"), TOPIC_ID, config, 0, background)) {
            copy.appendCopied(log.read(0, ALL, true).orElseThrow().records(), 1);
            assertEquals(1, copy.endOffset());
        }
    }

    @Test
    void 확정된_데까지만_지움() throws IOException {
        fillThreePerFile(9);
        config = new LogConfig(config.segmentBytes(), config.rollMillis(), 0, -1, 1000, 200, FlushConfig.DEFAULT);
        reopen();
        log.highWatermark(2);
        assertEquals(0, log.deleteOld(0));
        assertTrue(log.highWatermark(4));
        assertFalse(log.highWatermark(4));
        assertEquals(1, log.deleteOld(0));
        assertEquals(3, log.startOffset());
    }

    @Test
    void 소비자는_확정된_데까지만_읽음() throws IOException {
        fillThreePerFile(9);
        for (long visible = 0; visible <= 9; visible++) {
            log.highWatermark(visible);
            for (long offset = 0; offset <= 9; offset++) {
                PartitionLog.Slice slice = log.read(offset, ALL, true, true).orElseThrow();
                assertEquals(List.of(visible, 9L), List.of(slice.highWatermark(), slice.endOffset()));
                // 한 번에 파일 하나까지
                long end = Math.max(offset, Math.min(visible, offset / 3 * 3 + 3));
                assertEquals(between(offset, end), offsets(slice.records()), offset + "부터, " + visible + "까지");
                long waiting = log.bytesAfter(slice.position(), true);
                assertEquals(visible <= offset, waiting == 0);
                assertEquals(offset < 9, log.bytesAfter(slice.position(), false) != 0);
            }
        }
    }

    @Test
    void 잘라_낸_자리에_다시_쓴_것은_확정될_때까지_안_보임() throws IOException {
        fillThreePerFile(6);
        log.highWatermark(5);
        log.truncateTo(4);
        assertEquals(4, log.highWatermark());
        append(Batches.of(1, "x"));
        append(Batches.of(1, "y"));
        assertEquals(4, log.highWatermark());
        log.highWatermark(100);
        append(Batches.of(1, "z"));
        assertEquals(6, log.highWatermark());
    }
}
